package polecat

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/asyncpreflight"
)

// hq-tlcp6f: a polecat that brings up a docker compose stack in its worktree
// leaves it running after it finishes. On 8 Dec 'kasb-wseqk-demo' (6
// containers, about 150% CPU) ran for 3 h after shiny went idle-done. When a
// polecat completes (gt done) or is retired, the compose projects it started
// are stopped.
//
// Ownership: every compose container carries the label
// com.docker.compose.project.working_dir. A project belongs to the polecat
// only when EVERY container of that project, running or not, has its working
// dir inside <town>/<rig>/polecats/<name>/. Anything else is shared or not a
// polecat's: operator-work/, crew/, mayor/, refinery/, .runtime/kasb-infra,
// the engine's stacks.
//
// The working dir alone is not enough (review of hq-tlcp6f): project names are
// shared across polecats (run_local_kyc_journeys.sh defaults to
// 'kasb_local_kyc'; 'kasb_chrome_l6mjb_20261127' had containers from chrome
// and brahmin), and a polecat that starts another's stopped containers
// without recreating them keeps the other's labels. So a project is also
// required to:
//   - carry the polecat's name or its current/last hooked bead id in its
//     name, as whole '-'-separated tokens once both sides are lower-cased and
//     '.', '_' and '-' are treated alike ('kasb-wseqk-demo' for kasb-wseqk);
//     otherwise it is skipped as name-not-owned;
//   - have no container started (State.StartedAt) within the last 30
//     minutes, which is likely someone's live use; otherwise it is skipped as
//     recently-started. An unreadable start time also skips it.
// Missing a leak is acceptable (the leak detector reports leftovers);
// stopping someone else's stack is not.
//
// Never touched, whatever the working dir: the kasb-dev-infra project; a
// project named after the rig or the clone directory (every clone is
// <rig>/polecats/<name>/<rig>, so a plain `docker compose up` in any of them
// joins ONE shared project: 'kasb_core' holds the host-port postgres (5432)
// and temporal (7233) that all polecats use, with containers started from
// different polecats); and any project whose name marks it as preflight,
// candidate or staging-journey infrastructure. The native preflight
// database, kasb-preflight-postgres, is a plain container with no compose
// labels, so it never matches.
//
// Stop means `docker compose -p <project> stop`: containers and volumes are
// kept and `start` brings them back. Never down, never -v, never a prune.
// Docker may be missing or slow: every call has a short timeout, errors are
// logged and skipped, and nothing here fails gt done or retirement.

// ComposeRunner runs one docker command and returns its stdout.
type ComposeRunner func(ctx context.Context, args ...string) ([]byte, error)

// errDockerDisabledInTests keeps test binaries from reaching the real docker:
// tests inject a ComposeRunner.
var errDockerDisabledInTests = errors.New("real docker is disabled in tests; inject a ComposeRunner")

// DockerComposeRunner runs the real docker CLI.
func DockerComposeRunner(ctx context.Context, args ...string) ([]byte, error) {
	if testing.Testing() {
		return nil, errDockerDisabledInTests
	}
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: fixed docker subcommands
	cmd.WaitDelay = 2 * time.Second
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return out, fmt.Errorf("%w: %s", err, msg)
		}
		return out, err
	}
	return out, nil
}

// ComposeStop is one stopped (or failed) project, for logs and receipts.
type ComposeStop struct {
	Project    string `json:"project"`
	Containers int    `json:"containers"`
	Age        string `json:"age,omitempty"`
	Error      string `json:"error,omitempty"`
}

// ComposeStopOptions selects the polecat and injects effects.
type ComposeStopOptions struct {
	TownRoot string
	Rig      string
	Polecat  string
	// PolecatDir overrides <TownRoot>/<Rig>/polecats/<Polecat>.
	PolecatDir string
	// BeadIDs are the polecat's current and last hooked beads; a project
	// whose name carries one of them (or the polecat's name) can be its.
	BeadIDs []string

	Run  ComposeRunner        // nil: DockerComposeRunner
	Logf func(string, ...any) // nil: log.Printf
	Now  func() time.Time     // nil: time.Now
	// ListTimeout bounds the container listing, StopTimeout each project's
	// stop, Budget the whole call. Zero picks the defaults below.
	ListTimeout time.Duration
	StopTimeout time.Duration
	Budget      time.Duration
}

const (
	defaultComposeListTimeout = 10 * time.Second
	defaultComposeStopTimeout = 30 * time.Second
	defaultComposeBudget      = 60 * time.Second
	composeStopGraceSeconds   = "10"
	// composeRecentStart: a container started this recently is likely in
	// live use by someone, so its project is left alone.
	composeRecentStart = 30 * time.Minute
)

// composeNameTokens lower-cases name and treats '.', '_' and '-' alike.
func composeNameTokens(name string) string {
	name = strings.ToLower(strings.TrimSpace(name))
	return strings.Trim(strings.NewReplacer(".", "-", "_", "-").Replace(name), "-")
}

// composeNameOwned reports whether project carries the polecat's name or one
// of its bead ids as whole tokens ('kasb-wseqk-demo' carries kasb-wseqk;
// 'kasb-trust-x' does not carry the polecat 'rust').
func composeNameOwned(project, polecatName string, beadIDs []string) bool {
	hay := "-" + composeNameTokens(project) + "-"
	for _, id := range append([]string{polecatName}, beadIDs...) {
		if tok := composeNameTokens(id); tok != "" && strings.Contains(hay, "-"+tok+"-") {
			return true
		}
	}
	return false
}

// composeExcludedProjectName matches infrastructure that a polecat never owns.
var composeExcludedProjectName = regexp.MustCompile(`(^|[-_])(preflight|candidate|staging-journey|staging_journey)([-_]|$)`)

var composeNameUnsafe = regexp.MustCompile(`[^a-z0-9_-]`)

// composeProjectName is compose's default project name for a directory
// basename (lower case, only [a-z0-9_-]).
func composeProjectName(base string) string {
	return composeNameUnsafe.ReplaceAllString(strings.ToLower(base), "")
}

func composeProjectExcluded(project, rig string) string {
	switch {
	case project == "kasb-dev-infra":
		return "dev-infra project"
	case project == composeProjectName(rig):
		return "the rig's shared default project (every clone dir is named " + rig + ")"
	case composeExcludedProjectName.MatchString(project):
		return "preflight/candidate/staging-journey infrastructure"
	}
	return ""
}

type composeContainer struct {
	id         string
	project    string
	workingDir string
	state      string
	created    time.Time
}

// listComposeContainers reads every compose container (running or not).
func listComposeContainers(ctx context.Context, run ComposeRunner) ([]composeContainer, error) {
	out, err := run(ctx, "ps", "-a", "--no-trunc", "--filter", "label=com.docker.compose.project",
		"--format", "{{.ID}}\t"+`{{.Label "com.docker.compose.project"}}`+"\t"+`{{.Label "com.docker.compose.project.working_dir"}}`+"\t{{.State}}\t{{.CreatedAt}}")
	if err != nil {
		return nil, err
	}
	var containers []composeContainer
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Split(strings.TrimRight(line, "\r"), "\t")
		if len(fields) < 5 || strings.TrimSpace(fields[0]) == "" || strings.TrimSpace(fields[1]) == "" {
			continue
		}
		c := composeContainer{id: strings.TrimSpace(fields[0]), project: strings.TrimSpace(fields[1]), workingDir: strings.TrimSpace(fields[2]), state: strings.TrimSpace(fields[3])}
		// docker prints "2026-12-08 07:04:05 +0400 +04".
		if at, err := time.Parse("2006-01-02 15:04:05 -0700 MST", strings.TrimSpace(fields[4])); err == nil {
			c.created = at
		}
		containers = append(containers, c)
	}
	return containers, nil
}

// inspectStartTimes returns State.StartedAt per container id, in one call.
// A container never started reports the zero time.
func inspectStartTimes(ctx context.Context, run ComposeRunner, ids []string) (map[string]time.Time, error) {
	args := append([]string{"inspect", "--format", "{{.Id}}\t{{.State.StartedAt}}"}, ids...)
	out, err := run(ctx, args...)
	if err != nil {
		return nil, err
	}
	started := map[string]time.Time{}
	for _, line := range strings.Split(string(out), "\n") {
		id, at, ok := strings.Cut(strings.TrimSpace(line), "\t")
		if !ok || id == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(at))
		if err != nil {
			continue // unreadable: the project is skipped as start-time-unknown
		}
		started[id] = t
	}
	return started, nil
}

// pathInside reports whether path is dir or below it, after cleaning.
func pathInside(path, dir string) bool {
	if path == "" || dir == "" {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(dir), filepath.Clean(path))
	if err != nil || filepath.IsAbs(rel) {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// polecatOwnsWorkingDir reports whether a compose working dir lies inside the
// polecat's directory, comparing both the literal and symlink-resolved forms.
func polecatOwnsWorkingDir(workingDir string, polecatDirs []string) bool {
	if !filepath.IsAbs(workingDir) {
		return false
	}
	candidates := []string{workingDir}
	if resolved, err := filepath.EvalSymlinks(workingDir); err == nil {
		candidates = append(candidates, resolved)
	}
	for _, wd := range candidates {
		for _, dir := range polecatDirs {
			if pathInside(wd, dir) {
				return true
			}
		}
	}
	return false
}

// StopPolecatComposeProjects stops the compose projects the polecat owns and
// returns what it stopped. Best effort: it never returns an error.
func StopPolecatComposeProjects(opts ComposeStopOptions) []ComposeStop {
	logf := opts.Logf
	if logf == nil {
		logf = log.Printf
	}
	run := opts.Run
	if run == nil {
		run = DockerComposeRunner
	}
	now := time.Now
	if opts.Now != nil {
		now = opts.Now
	}
	listTimeout, stopTimeout, budget := opts.ListTimeout, opts.StopTimeout, opts.Budget
	if listTimeout <= 0 {
		listTimeout = defaultComposeListTimeout
	}
	if stopTimeout <= 0 {
		stopTimeout = defaultComposeStopTimeout
	}
	if budget <= 0 {
		budget = defaultComposeBudget
	}
	who := opts.Rig + "/" + opts.Polecat
	if (strings.TrimSpace(opts.TownRoot) == "" && strings.TrimSpace(opts.PolecatDir) == "") || !retirementName.MatchString(opts.Rig) || !retirementName.MatchString(opts.Polecat) {
		logf("compose stop %s: skipped: polecat not identified", who)
		return nil
	}
	polecatDir := filepath.Join(filepath.Clean(opts.TownRoot), opts.Rig, "polecats", opts.Polecat)
	if strings.TrimSpace(opts.PolecatDir) != "" {
		polecatDir = filepath.Clean(opts.PolecatDir)
	}
	if !filepath.IsAbs(polecatDir) || filepath.Base(polecatDir) != opts.Polecat || filepath.Base(filepath.Dir(polecatDir)) != "polecats" {
		logf("compose stop %s: skipped: %s is not a polecat directory", who, polecatDir)
		return nil
	}
	polecatDirs := []string{polecatDir}
	if resolved, err := filepath.EvalSymlinks(polecatDir); err == nil && resolved != polecatDir {
		polecatDirs = append(polecatDirs, resolved)
	}

	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	listCtx, listCancel := context.WithTimeout(ctx, listTimeout)
	containers, err := listComposeContainers(listCtx, run)
	listCancel()
	if err != nil {
		logf("compose stop %s: skipped: listing compose containers: %v", who, err)
		return nil
	}

	type project struct {
		owned   bool
		mine    int
		running int
		oldest  time.Time
		foreign string
		ids     []string
	}
	projects := map[string]*project{}
	for _, c := range containers {
		p := projects[c.project]
		if p == nil {
			p = &project{owned: true}
			projects[c.project] = p
		}
		p.ids = append(p.ids, c.id)
		if polecatOwnsWorkingDir(c.workingDir, polecatDirs) {
			p.mine++
		} else {
			p.owned = false
			if p.foreign == "" {
				p.foreign = c.workingDir
			}
		}
		if strings.EqualFold(c.state, "running") || strings.EqualFold(c.state, "restarting") || strings.EqualFold(c.state, "paused") {
			p.running++
			if !c.created.IsZero() && (p.oldest.IsZero() || c.created.Before(p.oldest)) {
				p.oldest = c.created
			}
		}
	}
	names := make([]string, 0, len(projects))
	for name := range projects {
		names = append(names, name)
	}
	sort.Strings(names)

	// Phase 1: ownership by working dir, exclusions and project name.
	var candidates, inspectIDs []string
	for _, name := range names {
		p := projects[name]
		if p.running == 0 {
			continue
		}
		// A project with a container in this polecat but others elsewhere
		// is shared: name it, so a leak there is visible, and leave it.
		if !p.owned {
			if p.mine > 0 {
				logf("compose stop %s: kept project %s (%d running): shared, also started from %s", who, name, p.running, p.foreign)
			}
			continue
		}
		if why := composeProjectExcluded(name, opts.Rig); why != "" {
			logf("compose stop %s: kept project %s (%d running): %s", who, name, p.running, why)
			continue
		}
		if !composeNameOwned(name, opts.Polecat, opts.BeadIDs) {
			logf("compose stop %s: kept project %s (%d running): name-not-owned (carries neither %s nor beads %v)", who, name, p.running, opts.Polecat, opts.BeadIDs)
			continue
		}
		candidates = append(candidates, name)
		inspectIDs = append(inspectIDs, p.ids...)
	}
	if len(candidates) == 0 {
		return nil
	}

	// Phase 2: one bounded inspect for the start times; a container started
	// within composeRecentStart is likely someone's live use.
	inspectCtx, inspectCancel := context.WithTimeout(ctx, listTimeout)
	started, err := inspectStartTimes(inspectCtx, run, inspectIDs)
	inspectCancel()
	if err != nil {
		logf("compose stop %s: skipped %v: start-time-unknown: inspecting containers: %v", who, candidates, err)
		return nil
	}

	var stopped []ComposeStop
	for _, name := range candidates {
		p := projects[name]
		recent, unknown := "", ""
		for _, id := range p.ids {
			at, ok := started[id]
			switch {
			case !ok:
				unknown = id
			case !at.IsZero() && now().Sub(at) < composeRecentStart:
				recent = fmt.Sprintf("%s started %s ago", shortContainerID(id), now().Sub(at).Round(time.Second))
			}
		}
		if recent != "" {
			logf("compose stop %s: kept project %s (%d running): recently-started (%s, under %s)", who, name, p.running, recent, composeRecentStart)
			continue
		}
		if unknown != "" {
			logf("compose stop %s: kept project %s (%d running): start-time-unknown for %s", who, name, p.running, shortContainerID(unknown))
			continue
		}
		age := ""
		if !p.oldest.IsZero() {
			age = now().Sub(p.oldest).Round(time.Minute).String()
		}
		entry := ComposeStop{Project: name, Containers: p.running, Age: age}
		if ctx.Err() != nil {
			entry.Error = "budget exhausted before stop"
			logf("compose stop %s: project %s (%d containers, age %s) not stopped: %s", who, name, p.running, ageOrUnknown(age), entry.Error)
			stopped = append(stopped, entry)
			continue
		}
		stopCtx, stopCancel := context.WithTimeout(ctx, stopTimeout)
		_, err := run(stopCtx, "compose", "-p", name, "stop", "-t", composeStopGraceSeconds)
		stopCancel()
		if err != nil {
			entry.Error = err.Error()
			logf("compose stop %s: project %s (%d containers, age %s) stop failed: %v", who, name, p.running, ageOrUnknown(age), err)
		} else {
			logf("compose stop %s: stopped project %s (%d containers, age %s); containers and volumes kept (docker compose -p %s start restores it)", who, name, p.running, ageOrUnknown(age), name)
		}
		stopped = append(stopped, entry)
	}
	return stopped
}

func shortContainerID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

func ageOrUnknown(age string) string {
	if age == "" {
		return "unknown"
	}
	return age
}

// stopComposeFn is what retirement and gt done call; tests replace it.
var stopComposeFn = StopPolecatComposeProjects

// runningPreflightIn reports a detached preflight still running in worktree.
var runningPreflightIn = func(rigPath, worktree string) string {
	return asyncpreflight.RunningForWorktree(rigPath, worktree, time.Now())
}

// composeStopSummary renders stops for a retirement receipt.
func composeStopSummary(stops []ComposeStop) string {
	parts := make([]string, 0, len(stops))
	for _, s := range stops {
		part := fmt.Sprintf("%s (%d containers, age %s)", s.Project, s.Containers, ageOrUnknown(s.Age))
		if s.Error != "" {
			part += " failed: " + s.Error
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, "; ")
}

// StopComposeForPolecat is the entry point for gt done: it stops the
// polecat's compose projects unless a detached preflight is still running in
// its worktree (the preflight may own a stack; retirement catches it later).
func StopComposeForPolecat(townRoot, rigName, polecatName string, beadIDs []string, logf func(string, ...any)) []ComposeStop {
	if logf == nil {
		logf = log.Printf
	}
	rigPath := filepath.Join(townRoot, rigName)
	if reason := runningPreflightIn(rigPath, filepath.Join(rigPath, "polecats", polecatName, rigName)); reason != "" {
		logf("compose stop %s/%s: deferred: %s", rigName, polecatName, reason)
		return nil
	}
	return stopComposeFn(ComposeStopOptions{TownRoot: townRoot, Rig: rigName, Polecat: polecatName, BeadIDs: beadIDs, Logf: logf})
}

// stderrLogf prints compose-stop lines to stderr (gt done output).
func stderrLogf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
}

// StderrComposeLogf is the logger gt done passes to StopComposeForPolecat.
var StderrComposeLogf = stderrLogf
