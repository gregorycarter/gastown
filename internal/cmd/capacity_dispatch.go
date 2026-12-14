package cmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/flock"
	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/config"
	"github.com/steveyegge/gastown/internal/doltserver"
	"github.com/steveyegge/gastown/internal/events"
	"github.com/steveyegge/gastown/internal/polecat"
	"github.com/steveyegge/gastown/internal/scheduler/capacity"
	"github.com/steveyegge/gastown/internal/style"
	"github.com/steveyegge/gastown/internal/witness"
)

// crossRigEscalationDebounce is the minimum interval between cross-rig prefix
// escalations for the same (rig, prefix) pair. Prevents alert spam when a
// stuck context keeps re-appearing on every dispatch tick.
const crossRigEscalationDebounce = time.Hour

// crossRigEscalationState tracks last-escalation timestamps per (rig, prefix).
// Process-local — debounce resets on daemon restart, which is fine: a new
// process should be allowed to surface the issue once.
var (
	crossRigEscalationMu   sync.Mutex
	crossRigEscalationLast = map[string]time.Time{}
)

// crossRigEscalationKey returns the debounce key for a (rig, prefix) pair.
func crossRigEscalationKey(rig, prefix string) string {
	return rig + "/" + prefix
}

// shouldFireCrossRigEscalation reports whether enough time has elapsed since
// the last escalation for this (rig, prefix) pair to fire a new one. Updates
// the timestamp on a positive answer.
func shouldFireCrossRigEscalation(rig, prefix string, now time.Time) bool {
	crossRigEscalationMu.Lock()
	defer crossRigEscalationMu.Unlock()
	key := crossRigEscalationKey(rig, prefix)
	if last, ok := crossRigEscalationLast[key]; ok && now.Sub(last) < crossRigEscalationDebounce {
		return false
	}
	crossRigEscalationLast[key] = now
	return true
}

// resetCrossRigEscalationStateForTest clears the debounce map. Test-only.
func resetCrossRigEscalationStateForTest() {
	crossRigEscalationMu.Lock()
	defer crossRigEscalationMu.Unlock()
	crossRigEscalationLast = map[string]time.Time{}
}

// fireCrossRigEscalation invokes `gt escalate` with a MEDIUM severity. Best
// effort — escalation failure is logged but does not block the dispatch path.
var fireCrossRigEscalation = func(rig, prefix, beadID string) {
	msg := fmt.Sprintf("cross-rig dispatch refused: rig=%s prefix=%s bead=%s — see gt-el4", rig, prefix, beadID)
	cmd := exec.Command("gt", "escalate", "--severity", "medium", "--reason", "cross-rig-prefix", msg)
	if err := cmd.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "%s cross-rig escalation failed: %v\n", style.Warning.Render("⚠"), err)
	}
}

// maxDispatchFailures is the maximum number of consecutive dispatch failures
// before a sling context is closed as circuit-broken.
const maxDispatchFailures = 3

type schedulerDispatchPlan struct {
	State       *capacity.SchedulerState
	MaxPolecats int
	BatchSize   int
	SpawnDelay  time.Duration
	Capacity    polecatCapacitySnapshot
	Scheduled   []scheduledBeadInfo
	Assessments []scheduledContextAssessment
	Ready       []capacity.PendingBead
	Plan        capacity.DispatchPlan
	WIPDeferred []capacity.Deferral
}

// shouldBlockRespawnFn is the per-bead respawn circuit breaker check (the one
// spawnPolecatForSling enforces). Injected for tests.
var shouldBlockRespawnFn = witness.ShouldBlockRespawn

// respawnLimitReason explains a respawn-limited bead.
func respawnLimitReason(workBeadID string) string {
	return "respawn-limit: reset with gt sling respawn-reset " + workBeadID
}

// schedulerRespawnHold returns the planning-time respawn-limit hold. Only
// fresh spawns hit the respawn breaker; same-worker recovery contexts resume
// an existing polecat and are never held here.
func schedulerRespawnHold(townRoot string) func(capacity.PendingBead) string {
	return func(b capacity.PendingBead) string {
		if b.Context != nil && b.Context.IsRecovery() {
			return ""
		}
		if b.WorkBeadID == "" || !shouldBlockRespawnFn(townRoot, b.WorkBeadID) {
			return ""
		}
		return respawnLimitReason(b.WorkBeadID)
	}
}

// errDispatchTickBudget defers a bead — leaves it queued with no recorded
// failure — when the dispatch tick has too little time left to finish another
// polecat spawn (hq-ttcq4j). Without this the daemon's whole-batch timeout
// SIGKILLed `gt scheduler run` after the first ~3.5 min spawn, so a tick landed
// at most one polecat while dozens were ready.
var errDispatchTickBudget = errors.New("dispatch tick budget exhausted")

// perSpawnDispatchBudget is the time one polecat spawn is expected to need; a
// tick stops starting new spawns once less than this remains before its
// deadline, so the daemon's outer timeout never SIGKILLs a spawn mid-flight.
const perSpawnDispatchBudget = 5 * time.Minute

// dispatchTickDeadline is the wall-clock deadline the daemon sets for this
// dispatch tick, or the zero time for a manual, untimed `gt scheduler run`.
func dispatchTickDeadline() time.Time {
	raw := os.Getenv("GT_SCHEDULER_DISPATCH_DEADLINE_UNIX")
	if raw == "" {
		return time.Time{}
	}
	sec, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || sec <= 0 {
		return time.Time{}
	}
	return time.Unix(sec, 0)
}

// isDispatchDeferral reports whether a dispatch error only defers this bead:
// its slot goes to the next ready bead in the same cycle.
func isDispatchDeferral(err error) bool {
	if errors.Is(err, errDispatchTickBudget) {
		return true
	}
	class := classifyDispatchFailure(err)
	return class == dispatchFailureRespawnLimit || class == dispatchFailureAndon
}

// loadSchedulerConfig returns the town scheduler config, or the defaults when
// none is configured.
func loadSchedulerConfig(townRoot string) (*capacity.SchedulerConfig, error) {
	settings, err := config.LoadOrCreateTownSettings(config.TownSettingsPath(townRoot))
	if err != nil {
		return nil, fmt.Errorf("loading town settings: %w", err)
	}
	if settings.Scheduler == nil {
		return capacity.DefaultSchedulerConfig(), nil
	}
	return settings.Scheduler, nil
}

// schedulerWIPCap builds the per-rig WIP cap from scheduler config and the
// capacity snapshot's per-rig pending-MR counts.
func schedulerWIPCap(cfg *capacity.SchedulerConfig, snapshot polecatCapacitySnapshot) capacity.WIPCap {
	return capacity.WIPCap{
		PendingMRs:   snapshot.PendingMRByRig,
		OpenMRs:      snapshot.OpenMRByRig,
		Backstop:     cfg.GetMaxOpenMRs,
		Limit:        cfg.GetMaxPendingMRs,
		ExemptLabels: cfg.GetWIPCapExemptLabels(),
	}
}

// annotateRespawnLimit marks ready assessments whose respawn limit is
// exhausted, so list/status show them paused with the reset command.
func annotateRespawnLimit(assessments []scheduledContextAssessment, hold func(capacity.PendingBead) string) {
	for i := range assessments {
		a := &assessments[i]
		a.respawnLimited = ""
		if !a.ready || a.fields == nil || hold == nil {
			continue
		}
		a.respawnLimited = hold(pendingBeadFromAssessment(*a))
	}
}

// annotateWIPCap marks ready assessments that the WIP cap holds back, so
// `gt scheduler list/status` show them as paused with the wip-cap reason.
func annotateWIPCap(assessments []scheduledContextAssessment, wip capacity.WIPCap) {
	for i := range assessments {
		a := &assessments[i]
		a.wipDeferred = ""
		if !a.ready || a.fields == nil {
			continue
		}
		reason := wip.RigReason(a.fields.TargetRig)
		if reason == "" {
			continue
		}
		if ok, _ := capacity.WIPCapExempt(pendingBeadFromAssessment(*a), wip.ExemptLabels); ok {
			continue
		}
		a.wipDeferred = reason
	}
}

// printWIPDeferrals logs one line per rig held by the WIP cap, in the same
// shape as the daemon's pressure deferrals.
func printWIPDeferrals(deferred []capacity.Deferral) {
	byRig := map[string][]string{}
	reasons := map[string]string{}
	var rigs []string
	for _, d := range deferred {
		if d.Kind == capacity.DeferralRespawnLimit {
			fmt.Printf("%s Skipping %s (%s); trying the next ready bead\n",
				style.Dim.Render("⏸"), d.Bead.WorkBeadID, d.Reason)
			continue
		}
		if _, seen := byRig[d.Rig]; !seen {
			rigs = append(rigs, d.Rig)
		}
		byRig[d.Rig] = append(byRig[d.Rig], d.Bead.WorkBeadID)
		reasons[d.Rig] = d.Reason
	}
	sort.Strings(rigs)
	for _, rig := range rigs {
		fmt.Printf("%s Deferring new work for rig %s: %s (%d bead(s) held: %s)\n",
			style.Dim.Render("⏸"), rig, reasons[rig], len(byRig[rig]), strings.Join(byRig[rig], ","))
	}
}

func buildSchedulerDispatchPlan(townRoot string, batchOverride int, cleanup bool) (*schedulerDispatchPlan, error) {
	state, err := capacity.LoadState(townRoot)
	if err != nil {
		return nil, fmt.Errorf("loading scheduler state: %w", err)
	}

	settingsPath := config.TownSettingsPath(townRoot)
	settings, err := config.LoadOrCreateTownSettings(settingsPath)
	if err != nil {
		return nil, fmt.Errorf("loading town settings: %w", err)
	}
	schedulerCfg := settings.Scheduler
	if schedulerCfg == nil {
		schedulerCfg = capacity.DefaultSchedulerConfig()
	}

	maxPolecats := schedulerCfg.GetMaxPolecats()
	batchSize := schedulerCfg.GetBatchSize()
	if batchOverride > 0 {
		batchSize = batchOverride
	}
	spawnDelay := schedulerCfg.GetSpawnDelay()

	if cleanup && !state.Paused && maxPolecats > 0 {
		if err := cleanupStaleContexts(townRoot); err != nil {
			return nil, fmt.Errorf("cleaning stale scheduler contexts: %w", err)
		}
	}

	assessments, blockedErr := assessScheduledContexts(townRoot)
	if blockedErr != nil {
		return nil, blockedErr
	}

	// Orphan-wisp unblock: a mol-polecat-work wisp left bonded to its work
	// bead by a killed polecat keeps the bead in `bd blocked` forever, so
	// the queue reports "N scheduled, 0 ready" and `bd ready` hides it too.
	// Closing the wisp is the operator's known remedy; do it here, guarded.
	if cleanup && !state.Paused && maxPolecats > 0 {
		if closed := sweepOrphanWispBlockers(townRoot, assessments, false); closed > 0 {
			assessments, blockedErr = assessScheduledContexts(townRoot)
			if blockedErr != nil {
				return nil, blockedErr
			}
		}
		pruneStaleHoldOverrides(assessments)
	}

	// One snapshot either way: it now carries an MR lookup per WIP-capped rig.
	var snapshot polecatCapacitySnapshot
	if cleanup {
		snapshot, err = polecatCapacitySnapshotForTown(townRoot)
	} else {
		snapshot, err = polecatCapacitySnapshotForTownNoCleanup(townRoot)
	}
	if err != nil {
		return nil, fmt.Errorf("loading polecat capacity: %w", err)
	}

	wipCap := schedulerWIPCap(schedulerCfg, snapshot)
	respawnHold := schedulerRespawnHold(townRoot)
	annotateRespawnLimit(assessments, respawnHold)
	annotateWIPCap(assessments, wipCap)
	annotateAndon(assessments, townRoot)
	ready := readySlingContextsFromAssessments(assessments)
	dispatchPlan, wipDeferred := planDispatchWithAndon(townRoot, snapshot.Free, batchSize, ready, wipCap, respawnHold)
	if len(ready) > 0 {
		switch {
		case state.Paused:
			dispatchPlan = capacity.DispatchPlan{Skipped: len(ready), Reason: "paused"}
		case maxPolecats <= 0:
			dispatchPlan = capacity.DispatchPlan{Skipped: len(ready), Reason: "direct-mode"}
		}
	}

	return &schedulerDispatchPlan{
		State:       state,
		MaxPolecats: maxPolecats,
		BatchSize:   batchSize,
		SpawnDelay:  spawnDelay,
		Capacity:    snapshot,
		Scheduled:   scheduledBeadInfosFromAssessments(assessments),
		Assessments: assessments,
		Ready:       ready,
		Plan:        dispatchPlan,
		WIPDeferred: wipDeferred,
	}, nil
}

// runSchedulerQueueHygiene performs the cleanup half of a dispatch tick with
// no dispatching: stale/circuit-broken context closure, admission-reservation
// TTL expiry, and the orphaned-wisp sweep.
//
// The pressure gate skips `gt scheduler run` entirely when the host is loaded,
// which also froze queue hygiene — so a saturated host accumulated stale
// contexts, expired reservations that still counted against capacity, and
// orphaned wisps precisely when it could least afford them. The daemon calls
// this instead of the full run when it defers dispatch.
func runSchedulerQueueHygiene(townRoot string, dryRun bool) error {
	if dryRun {
		assessments, err := assessScheduledContexts(townRoot)
		if err != nil {
			return fmt.Errorf("assessing scheduled contexts: %w", err)
		}
		fmt.Printf("Would clean %d scheduled context(s)\n", len(assessments))
		sweepOrphanWispBlockers(townRoot, assessments, true)
		return nil
	}

	runtimeDir := filepath.Join(townRoot, ".runtime")
	_ = os.MkdirAll(runtimeDir, 0755)
	fileLock := flock.New(filepath.Join(runtimeDir, "scheduler-dispatch.lock"))
	locked, err := fileLock.TryLock()
	if err != nil {
		return fmt.Errorf("acquiring dispatch lock: %w", err)
	}
	if !locked {
		// A full dispatch is running; it does this cleanup itself.
		return nil
	}
	defer func() { _ = fileLock.Unlock() }()

	if err := cleanupStaleContexts(townRoot); err != nil {
		return fmt.Errorf("cleaning stale scheduler contexts: %w", err)
	}
	if err := cleanupStalePolecatAdmissionReservations(townRoot, time.Now()); err != nil {
		return fmt.Errorf("cleaning stale polecat admission reservations: %w", err)
	}

	assessments, err := assessScheduledContexts(townRoot)
	if err != nil {
		return fmt.Errorf("assessing scheduled contexts: %w", err)
	}
	sweepOrphanWispBlockers(townRoot, assessments, false)
	pruneStaleHoldOverrides(assessments)
	return nil
}

// dispatchScheduledWork is the main dispatch loop for the capacity scheduler.
// Called by both `gt scheduler run` and the daemon heartbeat.
func dispatchScheduledWork(townRoot, actor string, batchOverride int, dryRun bool) (int, error) {
	return dispatchScheduledWorkFiltered(townRoot, actor, batchOverride, dryRun, nil)
}

// recoveryOnlyFilter keeps only same-worker recovery contexts (MR or dependency
// resume). Recovery drains the merge queue instead of adding to it, so the
// daemon still admits it while host pressure defers new work.
func recoveryOnlyFilter(b capacity.PendingBead) bool {
	if b.Context != nil && b.Context.IsRecovery() {
		return true
	}
	// Fixes to the landing machinery itself unblock the merge queue, so they
	// are admitted under pressure like recovery (operator policy 2026-09-28).
	for _, label := range b.Labels {
		if label == pressureAdmitLabel {
			return true
		}
	}
	return false
}

// pressureAdmitLabel marks new work that host pressure must not defer.
const pressureAdmitLabel = "landing-unblock"

// normalizeAdmitLabels trims whitespace and drops empty entries.
func normalizeAdmitLabels(labels []string) []string {
	var out []string
	for _, raw := range labels {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// recoveryOrLabelsFilter keeps same-worker recovery contexts, landing-unblock
// work, and (when admitLabels is non-empty) lightweight work matching any
// configured CPU-pressure-exempt label (matched case-insensitively).
func recoveryOrLabelsFilter(admitLabels []string) func(capacity.PendingBead) bool {
	admit := normalizeAdmitLabels(admitLabels)
	if len(admit) == 0 {
		return recoveryOnlyFilter
	}
	return func(b capacity.PendingBead) bool {
		if recoveryOnlyFilter(b) {
			return true
		}
		_, matched := hasAnyLabel(b.Labels, admit)
		return matched
	}
}

// dispatchScheduledWorkRecovery runs a pressure-gated dispatch pass admitting
// recovery contexts, landing-unblock beads, and any extra CPU-exempt labels.
func dispatchScheduledWorkRecovery(townRoot, actor string, batchOverride int, dryRun bool, admitLabels []string) (int, error) {
	admit := normalizeAdmitLabels(admitLabels)
	return dispatchScheduledWorkFilteredWithFeed(townRoot, actor, batchOverride, dryRun, recoveryOrLabelsFilter(admit), admit)
}

// filterDispatchPlan keeps only beads that keep returns true for, refilling the
// planned slots from the backfill so a matching bead deeper in the queue still
// dispatches. Planned beads that were dropped count as skipped.
func filterDispatchPlan(plan *capacity.DispatchPlan, keep func(capacity.PendingBead) bool) {
	if keep == nil {
		return
	}
	slots := len(plan.ToDispatch)
	var kept []capacity.PendingBead
	for _, pending := range append(append([]capacity.PendingBead{}, plan.ToDispatch...), plan.Backfill...) {
		if keep(pending) {
			kept = append(kept, pending)
		}
	}
	plan.Skipped += len(plan.ToDispatch)
	if len(kept) > slots {
		plan.ToDispatch, plan.Backfill = kept[:slots], kept[slots:]
	} else {
		plan.ToDispatch, plan.Backfill = kept, nil
	}
	plan.Skipped -= len(plan.ToDispatch)
	if plan.Skipped < 0 {
		plan.Skipped = 0
	}
}

func dispatchScheduledWorkFiltered(townRoot, actor string, batchOverride int, dryRun bool, keep func(capacity.PendingBead) bool) (int, error) {
	return dispatchScheduledWorkFilteredWithFeed(townRoot, actor, batchOverride, dryRun, keep, nil)
}

func dispatchScheduledWorkFilteredWithFeed(townRoot, actor string, batchOverride int, dryRun bool, keep func(capacity.PendingBead) bool, feedAllowLabels []string) (int, error) {
	if dryRun {
		dispatchPlan, err := buildSchedulerDispatchPlan(townRoot, batchOverride, false)
		if err != nil {
			return 0, fmt.Errorf("planning dispatch: %w", err)
		}
		sweepOrphanWispBlockers(townRoot, dispatchPlan.Assessments, true)
		filterDispatchPlan(&dispatchPlan.Plan, keep)
		dispatchPlan.Plan = validateDryRunDispatchPlan(townRoot, dispatchPlan.Plan)
		printSchedulerDryRunPlan(dispatchPlan)
		return 0, nil
	}

	// Acquire exclusive lock to prevent concurrent dispatch
	runtimeDir := filepath.Join(townRoot, ".runtime")
	_ = os.MkdirAll(runtimeDir, 0755)
	lockFile := filepath.Join(runtimeDir, "scheduler-dispatch.lock")
	fileLock := flock.New(lockFile)
	locked, err := fileLock.TryLock()
	if err != nil {
		return 0, fmt.Errorf("acquiring dispatch lock: %w", err)
	}
	if !locked {
		if isDaemonDispatch() {
			return 0, nil
		}
		return 0, fmt.Errorf("scheduler dispatch already in progress (lock held: %s)", lockFile)
	}
	defer func() { _ = fileLock.Unlock() }()

	// hq-do0x4b: the per-rig recovery walk (reconcileWaitingWorkers +
	// recoverDependencies) is a serial, per-worker bd + git ls-remote scan. On a
	// busy kasb town (20+ polecat dirs, 16 holding an open MR) that walk can
	// consume the whole daemon dispatch budget, so dispatch never reaches free
	// capacity and slots sit idle (observed: no dispatch 06:36-07:24Z with 29
	// ready and 3 free). Keep it off the critical path to dispatch:
	//   - a recovery-only pass (pressure defers new work) still runs the walk up
	//     front, because its only job is to produce recovery contexts for the
	//     filtered plan below;
	//   - a normal pass dispatches to free slots first and runs the walk
	//     afterwards (deferred, still under the dispatch lock), so a slow walk can
	//     never starve dispatch. Work the walk re-queues dispatches next tick.
	if isDaemonDispatch() {
		if keep != nil {
			runDaemonRecoveryWalkFn(townRoot)
		} else {
			defer runDaemonRecoveryWalkFn(townRoot)
		}
	}

	return withPassCaches(func() (int, error) {
		if len(feedAllowLabels) == 0 {
			return dispatchQueuedPlanFn(townRoot, actor, batchOverride, keep)
		}
		return dispatchQueuedPlanWithFeed(townRoot, actor, batchOverride, keep, feedAllowLabels)
	})
}

// withPassCaches runs one dispatch with the kasb-fxi7k per-pass read caches
// on (polecat list and reuse screen, open sling-context listings). They end
// when fn returns, before the deferred daemon recovery walk, so the walk
// reads live state.
func withPassCaches(fn func() (int, error)) (int, error) {
	endPolecatPass := polecat.BeginPass()
	defer endPolecatPass()
	endReadMemo := beads.BeginReadMemo()
	defer endReadMemo()
	return fn()
}

// dispatchQueuedPlan tops up the queue from `bd ready`, plans, and runs the
// dispatch cycle for the (possibly recovery-filtered) scheduled work. It is
// split from dispatchScheduledWorkFiltered so the daemon recovery-walk ordering
// (hq-do0x4b) can be asserted in a unit test through dispatchQueuedPlanFn,
// without the body reaching bd/git/tmux.
func dispatchQueuedPlan(townRoot, actor string, batchOverride int, keep func(capacity.PendingBead) bool) (int, error) {
	return dispatchQueuedPlanWithFeed(townRoot, actor, batchOverride, keep, nil)
}

func dispatchQueuedPlanWithFeed(townRoot, actor string, batchOverride int, keep func(capacity.PendingBead) bool, feedAllowLabels []string) (int, error) {
	// Supply step: top the queue up from `bd ready` before planning, so
	// dispatch never waits for a Mayor session to hand-pick work. No-op
	// unless scheduler.queue_floor > 0. Failure here is non-fatal — a
	// dispatch of what is already queued beats no dispatch at all.
	//
	// Under pure recovery-only pressure (keep != nil, no feedAllowLabels),
	// feeding is skipped so heavy new work stays out of the queue. Under
	// CPU-only pressure with feedAllowLabels (e.g. marketing/docs), feed ONLY
	// ready beads carrying one of those lightweight labels.
	if keep != nil && len(feedAllowLabels) == 0 {
		// recovery-only: no feed
	} else if keep != nil {
		if _, feedErr := autoFeedSchedulerWithAllowLabels(townRoot, 0, false, feedAllowLabels); feedErr != nil {
			fmt.Fprintf(os.Stderr, "%s scheduler scoped auto-feed failed: %v\n", style.Warning.Render("⚠"), feedErr)
		}
	} else if _, feedErr := autoFeedScheduler(townRoot, 0, false); feedErr != nil {
		fmt.Fprintf(os.Stderr, "%s scheduler auto-feed failed: %v\n", style.Warning.Render("⚠"), feedErr)
	}

	dispatchPlan, err := buildSchedulerDispatchPlan(townRoot, batchOverride, true)
	if err != nil {
		return 0, fmt.Errorf("planning dispatch: %w", err)
	}

	if dispatchPlan.State.Paused {
		if !isDaemonDispatch() {
			fmt.Printf("%s Scheduler is paused (by %s), skipping %d ready bead(s)\n",
				style.Dim.Render("⏸"), dispatchPlan.State.PausedBy, len(dispatchPlan.Ready))
		}
		return 0, nil
	}

	// Nothing to dispatch when scheduler is in direct dispatch or disabled mode.
	if dispatchPlan.MaxPolecats <= 0 {
		if !isDaemonDispatch() {
			if len(dispatchPlan.Scheduled) > 0 {
				fmt.Printf("%s %d context bead(s) still open from a previous deferred mode\n",
					style.Warning.Render("⚠"), len(dispatchPlan.Scheduled))
				fmt.Printf("  Use: gt scheduler clear  (close all sling context beads)\n")
				fmt.Printf("  Or:  gt config set scheduler.max_polecats N  (re-enable deferred dispatch)\n")
			} else {
				fmt.Println("No ready beads scheduled for dispatch")
			}
		}
		return 0, nil
	}

	printWIPDeferrals(dispatchPlan.WIPDeferred)
	filterDispatchPlan(&dispatchPlan.Plan, keep)

	// Wire up the DispatchCycle
	// Recovery admission is owned by the pressure-checked daemon tick. A
	// manual scheduler run may still dispatch ordinary work, but cannot burn
	// recovery retries or start a recovery around that pressure policy.
	if !isDaemonDispatch() {
		var admitted []capacity.PendingBead
		for _, pending := range dispatchPlan.Plan.ToDispatch {
			if pending.Context != nil && pending.Context.IsRecovery() {
				dispatchPlan.Plan.Skipped++
				continue
			}
			admitted = append(admitted, pending)
		}
		dispatchPlan.Plan.ToDispatch = admitted
		var backfill []capacity.PendingBead
		for _, pending := range dispatchPlan.Plan.Backfill {
			if pending.Context != nil && pending.Context.IsRecovery() {
				continue // already counted in Skipped by the planner
			}
			backfill = append(backfill, pending)
		}
		dispatchPlan.Plan.Backfill = backfill
	}
	successfulRigs := make(map[string]bool)
	// Track polecat names from dispatch results, keyed by context bead ID.
	polecatNames := make(map[string]string)
	// hq-ttcq4j: the tick's wall-clock deadline (set by the daemon), used to
	// size the batch to the time left; zero for a manual run (no limit).
	dispatchDeadline := dispatchTickDeadline()
	cycle := &capacity.DispatchCycle{
		Validate: func(b capacity.PendingBead) error {
			return validatePendingBeadForDispatch(townRoot, b, true)
		},
		Execute: func(b capacity.PendingBead) error {
			// hq-ttcq4j: do not start a spawn that cannot finish before the tick
			// deadline — leave it queued for the next tick. This sizes the batch
			// to the time left so the daemon's outer timeout never SIGKILLs a spawn
			// mid-flight (which would leak a half-created worktree + reservation).
			if !dispatchDeadline.IsZero() && time.Until(dispatchDeadline) < perSpawnDispatchBudget {
				return errDispatchTickBudget
			}
			// kasb-fxi7k: a sling writes beads (some through subprocesses) and
			// changes a polecat; drop memoised reads on both sides of it.
			beads.InvalidateReadMemo()
			result, err := dispatchSingleBead(b, townRoot, actor)
			beads.InvalidateReadMemo()
			if err != nil {
				polecat.InvalidatePass()
				return err
			}
			if result != nil && result.PolecatName != "" {
				polecat.InvalidatePassPolecatAllRigs(result.PolecatName)
			} else {
				polecat.InvalidatePass()
			}
			// Track side effects here (Execute runs exactly once, never retried).
			if result != nil && result.PolecatName != "" {
				polecatNames[b.ID] = result.PolecatName
			}
			if b.TargetRig != "" {
				successfulRigs[b.TargetRig] = true
			}
			_ = events.LogFeed(events.TypeSchedulerDispatch, actor,
				events.SchedulerDispatchPayload(b.WorkBeadID, b.TargetRig, polecatNames[b.ID]))
			return nil
		},
		OnSuccess: func(b capacity.PendingBead) error {
			// OnSuccess may be retried — only do the close here, no side effects.
			// Route to the correct rig's beads dir (GH#3468).
			return beadsForPendingContext(townRoot, b).CloseSlingContext(b.ID, "dispatched")
		},
		OnFailure: func(b capacity.PendingBead, err error) {
			// hq-ttcq4j: a tick-budget deferral is not a failure — the bead never
			// started; leave its context queued for the next tick, record nothing.
			if errors.Is(err, errDispatchTickBudget) {
				fmt.Fprintf(os.Stderr, "%s Dispatch tick out of time; leaving %s queued for the next tick\n",
					style.Dim.Render("○"), b.WorkBeadID)
				return
			}
			var onSuccessErr *capacity.ErrOnSuccessFailed
			var admissionErr *polecatCapacityAdmissionError
			if errors.As(err, &onSuccessErr) {
				// Polecat launched but context close failed — not a true dispatch failure.
				// Log a distinct warning so operators can distinguish from "polecat never launched".
				fmt.Fprintf(os.Stderr, "%s Dispatch of %s succeeded but context close failed: %v\n",
					style.Warning.Render("⚠"), b.WorkBeadID, err)
				// Last-resort close attempt to prevent double-dispatch on next cycle.
				// OnSuccess already retried 2x; this is a final attempt before circuit-breaking.
				ctxBeads := beadsForPendingContext(townRoot, b)
				if closeErr := ctxBeads.CloseSlingContext(b.ID, "dispatch-close-failed"); closeErr != nil {
					fmt.Fprintf(os.Stderr, "%s CRITICAL: last-resort close of %s failed — risk of double-dispatch for %s: %v\n",
						style.Warning.Render("⚠"), b.ID, b.WorkBeadID, closeErr)
				} else {
					// Last-resort close succeeded — context is now closed.
					// Log feed event so dashboards can detect bead DB degradation.
					_ = events.LogFeed(events.TypeSchedulerCloseRetry, actor,
						events.SchedulerDispatchPayload(b.WorkBeadID, b.TargetRig, polecatNames[b.ID]))
					// Skip recordDispatchFailure to avoid writing to a closed context.
					return
				}
			} else if errors.As(err, &admissionErr) {
				fmt.Fprintf(os.Stderr, "%s Capacity full while dispatching %s; leaving context queued: %v\n",
					style.Dim.Render("○"), b.WorkBeadID, err)
				return
			} else {
				_ = events.LogFeed(events.TypeSchedulerDispatchFailed, actor,
					events.SchedulerDispatchFailedPayload(b.WorkBeadID, b.TargetRig, err.Error()))
			}
			recordDispatchFailure(beadsForPendingContext(townRoot, b), b, err)
		},
		IsDeferral: isDispatchDeferral,
		SpawnDelay: dispatchPlan.SpawnDelay,
	}

	report, err := cycle.RunPlan(dispatchPlan.Plan)
	if err != nil {
		return 0, fmt.Errorf("dispatch cycle failed: %w", err)
	}
	if len(dispatchPlan.Plan.ToDispatch) > 0 && report.Dispatched == 0 && report.Failed == 0 && report.Deferred == 0 {
		return 0, fmt.Errorf("scheduler dispatch invariant violation: plan had %d dispatchable bead(s) but no dispatch result", len(dispatchPlan.Plan.ToDispatch))
	}

	// Wake rig agents for each unique rig that had successful dispatches.
	for rig := range successfulRigs {
		wakeRigAgents(rig)
	}

	// Update runtime state with fresh read to avoid clobbering concurrent pause.
	if report.Dispatched > 0 {
		freshState, err := capacity.LoadState(townRoot)
		if err != nil {
			fmt.Printf("%s Could not reload scheduler state: %v\n", style.Dim.Render("Warning:"), err)
		} else {
			freshState.RecordDispatch(report.Dispatched)
			if err := capacity.SaveState(townRoot, freshState); err != nil {
				fmt.Printf("%s Could not save scheduler state: %v\n", style.Dim.Render("Warning:"), err)
			}
		}
	}

	if report.Dispatched > 0 || report.Failed > 0 || report.Deferred > 0 {
		fmt.Printf("\n%s Dispatched %d, failed %d, deferred %d (reason: %s)\n",
			style.Bold.Render("✓"), report.Dispatched, report.Failed, report.Deferred, report.Reason)
	} else if report.Skipped > 0 {
		printDispatchNoOp(report, dispatchPlan.Capacity)
	} else if !isDaemonDispatch() {
		printDispatchNoOp(report, dispatchPlan.Capacity)
	}

	return report.Dispatched, nil
}

// runDaemonRecoveryWalk preserves completed-but-waiting workers and re-queues
// dependency-unblocked work for every rig that has a live checkout here. It is a
// serial, per-worker bd + git ls-remote scan, so callers keep it off the
// critical path to dispatch (hq-do0x4b): a normal daemon pass defers it until
// after dispatch, a recovery-only pass runs it up front.
//
// hq-bcaobx: recover each rig that actually has a checkout here, not once with
// no rig — which defaulted to the removed hisn rig and made bd fail every tick
// with cmd.Dir set to the missing hisn/mayor/rig.
func runDaemonRecoveryWalk(townRoot string) {
	for _, rig := range recoverableRigs(townRoot) {
		if _, err := reconcileWaitingWorkers(townRoot, false, rig); err != nil {
			fmt.Fprintf(os.Stderr, "waiting worker recovery (%s): %v\n", rig, err)
		}
		if _, err := recoverDependencies(townRoot, false, rig); err != nil {
			fmt.Fprintf(os.Stderr, "dependency recovery (%s): %v\n", rig, err)
		}
	}
}

// Seams for the daemon recovery-walk ordering (hq-do0x4b): a unit test overrides
// both to assert a normal pass dispatches before the walk and a recovery-only
// pass runs the walk first. Production always uses the real implementations.
var (
	runDaemonRecoveryWalkFn = runDaemonRecoveryWalk
	dispatchQueuedPlanFn    = dispatchQueuedPlan
)

func printSchedulerDryRunPlan(dispatchPlan *schedulerDispatchPlan) {
	if dispatchPlan.State.Paused {
		fmt.Printf("Scheduler is paused (by %s); %d ready bead(s) not dispatched\n",
			dispatchPlan.State.PausedBy, len(dispatchPlan.Ready))
		return
	}
	if dispatchPlan.MaxPolecats <= 0 {
		if len(dispatchPlan.Scheduled) == 0 {
			fmt.Println("No ready beads scheduled for dispatch")
			return
		}
		fmt.Printf("Scheduler is in direct dispatch mode (scheduler.max_polecats=%d); %d open context bead(s) will not dispatch\n",
			dispatchPlan.MaxPolecats, len(dispatchPlan.Scheduled))
		return
	}
	printWIPDeferrals(dispatchPlan.WIPDeferred)
	printDryRunPlan(dispatchPlan.Plan, dispatchPlan.Capacity, dispatchPlan.BatchSize)
}

func printDispatchNoOp(report capacity.DispatchReport, snapshot polecatCapacitySnapshot) {
	switch report.Reason {
	case "none":
		fmt.Println("No ready beads scheduled for dispatch")
	case "wip-cap":
		fmt.Printf("\n%s WIP cap: %d ready bead(s) deferred until pending MRs land\n",
			style.Dim.Render("⏸"), report.Skipped)
	case "respawn-limit", "respawn-limit+wip-cap":
		fmt.Printf("\n%s No dispatchable beads: %d ready bead(s) held (reason: %s)\n",
			style.Dim.Render("⏸"), report.Skipped, report.Reason)
	case "capacity":
		fmt.Printf("\n%s No capacity: %d ready bead(s) waiting (working: %d recovery_blocked: %d reservations: %d reusable_idle: %d pending_mr: %d)\n",
			style.Dim.Render("○"), report.Skipped, snapshot.Working, snapshot.RecoveryBlocked, snapshot.Reservations, snapshot.ReusableIdle, snapshot.PendingMR)
	default:
		fmt.Printf("\n%s No dispatchable beads (reason: %s, skipped: %d)\n",
			style.Dim.Render("○"), report.Reason, report.Skipped)
	}
}

// printDryRunPlan displays a dry-run dispatch plan.
func printDryRunPlan(plan capacity.DispatchPlan, snapshot polecatCapacitySnapshot, batchSize int) {
	if plan.Reason == "none" {
		fmt.Println("No ready beads scheduled for dispatch")
		return
	}

	capStr := "unlimited"
	if snapshot.Max > 0 {
		capStr = fmt.Sprintf("%d free of %d (working: %d, recovery_blocked: %d, reservations: %d, reusable_idle: %d, pending_mr: %d)",
			snapshot.Free, snapshot.Max, snapshot.Working, snapshot.RecoveryBlocked, snapshot.Reservations, snapshot.ReusableIdle, snapshot.PendingMR)
	}

	totalReady := len(plan.ToDispatch) + plan.Skipped
	if len(plan.ToDispatch) == 0 {
		switch plan.Reason {
		case "capacity":
			fmt.Printf("No capacity: %s, %d ready bead(s) waiting\n", capStr, totalReady)
		case "wip-cap":
			fmt.Printf("No dispatchable beads: WIP cap holds %d ready bead(s) until pending MRs land\n", totalReady)
		case "validation":
			fmt.Printf("No dispatchable beads: validation failed for %d candidate(s)\n", totalReady)
		default:
			fmt.Printf("No dispatchable beads: reason=%s, %d candidate(s) skipped\n", plan.Reason, totalReady)
		}
		return
	}

	fmt.Printf("%s Would dispatch %d bead(s) (capacity: %s, batch: %d, ready: %d, reason: %s)\n",
		style.Bold.Render("📋"), len(plan.ToDispatch), capStr, batchSize, totalReady, plan.Reason)
	for _, b := range plan.ToDispatch {
		fmt.Printf("  Would dispatch: %s → %s\n", b.WorkBeadID, b.TargetRig)
	}
}

// beadsForContext returns a Beads instance that can operate on a sling context
// bead. Sling contexts live in the target rig's beads dir (GH#3468), so we
// resolve the dir from the context's TargetRig field. Falls back to HQ if
// the target rig is unknown (e.g., invalid context with nil fields).
func beadsForContext(townRoot string, fields *capacity.SlingContextFields) *beads.Beads {
	if fields != nil && fields.TargetRig != "" {
		rigBeadsDir := doltserver.FindRigBeadsDir(townRoot, fields.TargetRig)
		if rigBeadsDir != "" {
			return beads.NewWithBeadsDir(townRoot, rigBeadsDir)
		}
	}
	// Fallback to HQ for contexts without a valid TargetRig
	return beads.NewWithBeadsDir(townRoot, filepath.Join(townRoot, ".beads"))
}

func beadsForPendingContext(townRoot string, b capacity.PendingBead) *beads.Beads {
	if b.ContextBeadsDir != "" {
		workDir := b.ContextWorkDir
		if workDir == "" {
			workDir = filepath.Dir(b.ContextBeadsDir)
		}
		return beads.NewWithBeadsDir(workDir, b.ContextBeadsDir)
	}
	return beadsForContext(townRoot, b.Context)
}

type slingContextRecord struct {
	issue    *beads.Issue
	workDir  string
	beadsDir string
}

type scheduledContextAssessment struct {
	context           slingContextRecord
	fields            *capacity.SlingContextFields
	info              beadStatusInfo
	found             bool
	blocked           bool
	blockedUnknown    bool
	blockers          []string
	ready             bool
	recoveryError     string
	unblocksPreserved int
	// wipDeferred is the WIP-cap reason when the row is ready but its rig
	// is at scheduler.max_pending_mrs; "" otherwise.
	wipDeferred string
	// respawnLimited is the hold reason when the row is ready but its
	// per-bead respawn limit is exhausted; "" otherwise.
	respawnLimited string
	// andonHold is the incident-controller hold; only explicit recovery sources bypass it.
	andonHold string
	// rigHold is "rig parked"/"rig docked" when the target rig takes no
	// work; its work bead is not read at all.
	rigHold string
	// held is the dispatch-hold label (autofeed exclude list or
	// dispatch:hold) on the work bead now; "" otherwise (hq-mw7902).
	held string
	// pendingMR is the non-terminal merge request whose source_issue is this
	// work bead; "" otherwise (hq-gc6ys4). Such a bead is in flight.
	pendingMR string
}

// pauseReason explains, in one short phrase, why `gt scheduler list` shows a
// row as paused. "Scheduled, 0 ready" with no reason is the shape that hid
// every silent stall; every non-ready row must be able to say why.
func (a scheduledContextAssessment) pauseReason() string {
	if a.ready {
		if a.andonHold != "" {
			return a.andonHold
		}
		if a.respawnLimited != "" {
			return a.respawnLimited
		}
		return a.wipDeferred
	}
	if a.rigHold != "" {
		return a.rigHold
	}
	if a.held != "" {
		return "held: " + a.held
	}
	if a.pendingMR != "" {
		return "open MR " + a.pendingMR
	}
	if a.recoveryError != "" {
		return "recovery: " + a.recoveryError
	}
	if a.fields != nil && a.fields.DispatchFailures >= maxDispatchFailures {
		return "respawn-limit"
	}
	if a.blockedUnknown {
		return "blocked-unknown (bd blocked query failed)"
	}
	if a.blocked {
		if len(a.blockers) > 0 {
			return "blocked-by " + strings.Join(a.blockers, ",")
		}
		return "blocked-by <unknown>"
	}
	if !a.found {
		return "work bead not found"
	}
	for _, label := range a.info.Labels {
		if label == "backlog-container" {
			return "tracking-container (dispatch its children)"
		}
	}
	assignee := strings.TrimSpace(a.info.Assignee)
	if assignee == "" {
		assignee = "<none>"
	}
	return fmt.Sprintf("status=%s assignee=%s", a.info.Status, assignee)
}

func beadsForContextRecord(rec slingContextRecord) *beads.Beads {
	return beads.NewWithBeadsDir(rec.workDir, rec.beadsDir)
}

// cleanupStaleContexts closes invalid and stale sling context beads.
// Called explicitly before the dispatch cycle to separate cleanup from querying.
func cleanupStaleContexts(townRoot string) error {
	// kasb-fxi7k: cleanup writes fields derived from what it reads, so it
	// reads live rather than from the pass memo.
	beads.InvalidateReadMemo()
	contexts, err := listAllSlingContextRecords(townRoot)
	if err != nil {
		return err
	}

	// First pass: close invalid and circuit-broken contexts, collect work bead IDs
	// that need status checks for stale detection.
	var staleCheckContexts []slingContextRecord
	var staleCheckFields []*capacity.SlingContextFields
	for _, ctx := range contexts {
		fields := beads.ParseSlingContextFields(ctx.issue.Description)
		if fields == nil {
			_ = beadsForContextRecord(ctx).CloseSlingContext(ctx.issue.ID, "invalid-context")
			continue
		}
		// Forget failures older than the decay window before judging the
		// breaker, so a context is not circuit-broken by three unrelated
		// incidents spread across a day.
		if decayDispatchFailures(fields, time.Now()) {
			if err := beadsForContextRecord(ctx).UpdateSlingContextFields(ctx.issue.ID, fields); err != nil {
				fmt.Fprintf(os.Stderr, "%s could not decay dispatch failures on %s: %v\n",
					style.Dim.Render("○"), ctx.issue.ID, err)
			}
		}
		if fields.DispatchFailures >= maxDispatchFailures {
			_ = beadsForContextRecord(ctx).CloseSlingContext(ctx.issue.ID, "circuit-broken")
			continue
		}
		staleCheckContexts = append(staleCheckContexts, ctx)
		staleCheckFields = append(staleCheckFields, fields)
	}

	if len(staleCheckContexts) == 0 {
		return nil
	}

	// Collect work bead IDs to fetch
	workBeadIDs := make([]string, 0, len(staleCheckFields))
	for _, fields := range staleCheckFields {
		workBeadIDs = append(workBeadIDs, fields.WorkBeadID)
	}

	// Batch-fetch work bead info for only the specific IDs we need
	workBeadInfo := batchFetchBeadInfoByIDs(townRoot, workBeadIDs)

	// Second pass: close contexts whose work beads are stale.
	// Note: in_progress is intentionally excluded — the work bead is being
	// actively worked, and bd ready won't return it, so the dispatch query
	// already prevents re-dispatch. The context stays open until the polecat
	// finishes and the bead transitions to closed/tombstone.
	for i, ctx := range staleCheckContexts {
		fields := staleCheckFields[i]
		info, found := workBeadInfo[fields.WorkBeadID]
		// A recovery deliberately retains the existing hooked/in-progress source.
		if fields.IsRecovery() && found && (info.Status == "hooked" || info.Status == "in_progress") {
			continue
		}
		if found && (info.Status == "hooked" || info.Status == "closed" || info.Status == "tombstone") {
			_ = beadsForContextRecord(ctx).CloseSlingContext(ctx.issue.ID, "stale-work-bead")
		}
	}
	return nil
}

// beadStatusInfo holds batch-fetched bead status, title, labels, assignee and
// priority. Assignee and Priority are what separate a genuinely stalled
// context from a working one, and what orders the dispatch queue.
type beadStatusInfo struct {
	Status    string
	Title     string
	Labels    []string
	Assignee  string
	Priority  int
	CreatedAt string
}

func beadStatusInfoFromBeadInfo(info *beadInfo) beadStatusInfo {
	if info == nil {
		return beadStatusInfo{}
	}
	return beadStatusInfo{
		Status:    info.Status,
		Title:     info.Title,
		Labels:    info.Labels,
		Assignee:  info.Assignee,
		Priority:  info.Priority,
		CreatedAt: info.CreatedAt,
	}
}

// bdShowBatchSize bounds the IDs passed to one `bd show --json` call so a
// large queue never builds an unbounded argv; each chunk is one bd round-trip.
const bdShowBatchSize = 40

// bdShowBatchFn runs one batched `bd show --json <ids...>` against beadsDir.
// Injected for tests.
var bdShowBatchFn = func(beadsDir string, ids []string) ([]byte, error) {
	// Use Beads wrapper to get proper BEADS_DIR resolution, --allow-stale,
	// and BEADS_DOLT_PORT translation (matching how all other bd-invoking
	// functions work).
	b := beads.NewWithBeadsDir(filepath.Dir(beadsDir), beadsDir)
	args := append([]string{"show", "--json"}, ids...)
	return b.Run(args...)
}

// beadInfoFallbackFn is the per-ID lookup used only for IDs the routed batch
// did not return. Injected for tests.
var beadInfoFallbackFn = getBeadInfoFromTownRoot

// chunkIDs splits ids into consecutive slices of at most size elements.
func chunkIDs(ids []string, size int) [][]string {
	if size <= 0 {
		size = len(ids)
	}
	var chunks [][]string
	for start := 0; start < len(ids); start += size {
		end := start + size
		if end > len(ids) {
			end = len(ids)
		}
		chunks = append(chunks, ids[start:end])
	}
	return chunks
}

// batchFetchBeadInfoByIDs returns a map of bead ID → status+title+labels for specific beads.
// Uses `bd show` with multiple IDs per rig directory instead of fetching all beads.
// This avoids the O(minutes) latency of `bd list --all --json --limit=0` on large repos.
// IDs are grouped by their routed beads dir and chunked (bdShowBatchSize), so
// the command costs ceil(N/bdShowBatchSize) bd calls per database.
func batchFetchBeadInfoByIDs(townRoot string, ids []string) map[string]beadStatusInfo {
	result := make(map[string]beadStatusInfo)
	if len(ids) == 0 {
		return result
	}

	requestedIDs := uniqueNonEmptyIDs(ids)
	idsByBeadsDir := groupBeadIDsByResolvedBeadsDir(townRoot, requestedIDs)
	beadsDirs := make([]string, 0, len(idsByBeadsDir))
	for beadsDir := range idsByBeadsDir {
		beadsDirs = append(beadsDirs, beadsDir)
	}
	sort.Strings(beadsDirs)
	for _, beadsDir := range beadsDirs {
		// Route IDs directly instead of trying every beads dir; scheduler
		// status/list/run sit on operator hot paths, and repeated bd show
		// fanout dominates latency in large towns.
		for _, chunk := range chunkIDs(idsByBeadsDir[beadsDir], bdShowBatchSize) {
			out, err := bdShowBatchFn(beadsDir, chunk)
			if err != nil {
				continue
			}
			var items []struct {
				ID        string   `json:"id"`
				Status    string   `json:"status"`
				Title     string   `json:"title"`
				Labels    []string `json:"labels"`
				Assignee  string   `json:"assignee"`
				Priority  int      `json:"priority"`
				CreatedAt string   `json:"created_at"`
			}
			if err := json.Unmarshal(out, &items); err != nil {
				continue
			}
			for _, item := range items {
				result[item.ID] = beadStatusInfo{
					Status:    item.Status,
					Title:     item.Title,
					Labels:    item.Labels,
					Assignee:  item.Assignee,
					Priority:  item.Priority,
					CreatedAt: item.CreatedAt,
				}
			}
		}
	}

	for _, id := range requestedIDs {
		if _, found := result[id]; found {
			continue
		}
		info, err := beadInfoFallbackFn(townRoot, id)
		if err != nil {
			continue
		}
		result[id] = beadStatusInfoFromBeadInfo(info)
	}
	return result
}

func uniqueNonEmptyIDs(ids []string) []string {
	result := make([]string, 0, len(ids))
	seen := make(map[string]bool)
	for _, id := range ids {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		result = append(result, id)
	}
	return result
}

func groupBeadIDsByResolvedBeadsDir(townRoot string, ids []string) map[string][]string {
	townBeadsDir := filepath.Join(townRoot, ".beads")
	idsByBeadsDir := make(map[string][]string)
	seen := make(map[string]bool)
	for _, id := range ids {
		if id == "" {
			continue
		}
		beadsDir := beads.ResolveBeadsDirForID(townBeadsDir, id)
		key := beadsDir + "\x00" + id
		if seen[key] {
			continue
		}
		seen[key] = true
		idsByBeadsDir[beadsDir] = append(idsByBeadsDir[beadsDir], id)
	}
	return idsByBeadsDir
}

func assessScheduledContexts(townRoot string) ([]scheduledContextAssessment, error) {
	contexts, err := listAllSlingContextRecords(townRoot)
	if err != nil {
		return nil, err
	}
	if len(contexts) == 0 {
		return nil, nil
	}

	candidates := make([]scheduledContextAssessment, 0, len(contexts))
	workBeadIDs := make([]string, 0, len(contexts))
	for _, ctx := range contexts {
		fields := beads.ParseSlingContextFields(ctx.issue.Description)
		if fields == nil || fields.WorkBeadID == "" || fields.TargetRig == "" {
			continue
		}
		if fields.DispatchFailures >= maxDispatchFailures {
			continue
		}
		candidates = append(candidates, scheduledContextAssessment{context: ctx, fields: fields})
		workBeadIDs = append(workBeadIDs, fields.WorkBeadID)
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	sort.Slice(candidates, func(i, j int) bool {
		fi := candidates[i].fields
		fj := candidates[j].fields
		if fi.EnqueuedAt != fj.EnqueuedAt {
			return fi.EnqueuedAt < fj.EnqueuedAt
		}
		return candidates[i].context.issue.ID < candidates[j].context.issue.ID
	})

	// Parked/docked rigs take no work: do not read their work beads or scan
	// their databases. Their rows stay visible as paused "rig parked".
	rigHolds := scheduledRigHolds(townRoot, candidates)
	if len(rigHolds) > 0 {
		kept := workBeadIDs[:0]
		for _, c := range candidates {
			if rigHolds[c.fields.TargetRig] == "" {
				kept = append(kept, c.fields.WorkBeadID)
			}
		}
		workBeadIDs = kept
	}

	workBeadInfo := batchFetchBeadInfoByIDs(townRoot, workBeadIDs)
	// Only databases that hold a found work bead need a `bd blocked` scan. A
	// missing ID is never ready and already reports "work bead not found";
	// routing it (e.g. "[deleted:...]" falls back to the town DB) used to
	// trigger a whole-database bd blocked scan of HQ that dominated status
	// latency (hisn-4s8b.2).
	blockedQueryIDs := foundWorkBeadIDs(workBeadIDs, workBeadInfo)
	blockers, blockedSources, blockedUnknownIDs, blockedErr := listBlockedWorkBeadBlockersAndSourcesWithRunner(townRoot, blockedQueryIDs, blockedWorkQueryFn)
	blockedWorkIDs := make(map[string]bool, len(blockers))
	for id := range blockers {
		blockedWorkIDs[id] = true
	}

	schedulerCfg, cfgErr := loadSchedulerConfig(townRoot)
	if cfgErr != nil {
		schedulerCfg = nil // default deny-list
	}

	// hq-gc6ys4: read the merge queue itself, not only the awaiting-merge label.
	pendingMRs := pendingMRSourcesFn(townRoot, blockedQueryIDs)

	seenWork := make(map[string]bool)
	assessments := make([]scheduledContextAssessment, 0, len(candidates))
	for _, candidate := range candidates {
		workBeadID := candidate.fields.WorkBeadID
		if seenWork[workBeadID] {
			continue
		}
		seenWork[workBeadID] = true

		if hold := rigHolds[candidate.fields.TargetRig]; hold != "" {
			candidate.rigHold = hold
			candidate.ready = false
			assessments = append(assessments, candidate)
			continue
		}

		info, found := workBeadInfo[workBeadID]
		candidate.info = info
		candidate.found = found
		candidate.blocked = blockedWorkIDs[workBeadID]
		candidate.blockedUnknown = blockedUnknownIDs[workBeadID]
		candidate.blockers = blockers[workBeadID]
		candidate.ready = isScheduledWorkBeadReady(workBeadID, info, found, blockedWorkIDs, blockedUnknownIDs)
		if candidate.fields.IsRecovery() {
			// This validates the original MR plus inherited dependencies directly;
			// awaiting-merge and an existing molecule are not new-work blockers.
			_, resumeErr := validateMQResumeContext(townRoot, candidate.fields)
			candidate.ready = resumeErr == nil
			if resumeErr != nil {
				candidate.recoveryError = resumeErr.Error()
			}
		}
		applyPendingMRGuard(&candidate, pendingMRs)
		applyDispatchHold(&candidate, schedulerCfg)
		assessments = append(assessments, candidate)
	}

	// Re-order by work-bead priority now that `bd show` has been read. The
	// first sort above only had EnqueuedAt, which is what dedup needs to be
	// deterministic; dispatch order is a different question, and a P0 must
	// not wait behind a P3 that happened to be enqueued first.
	// bd blocked includes off-queue sources. Rank ready prerequisites of
	// preserved product work without overriding priority, holds or admission.
	// bd blocked already returned status, labels and assignee for every blocked
	// source in the dependency graph. Reuse that snapshot for prerequisite
	// ranking. Fetching every blocked source again made scheduler status/list
	// fan out across the entire rig and, after one imperfect batch, degrade to
	// one bounded bd show process per unrelated source or wisp.
	counts := preservedPrerequisiteCounts(blockers, blockedSources)
	for i := range assessments {
		assessments[i].unblocksPreserved = counts[assessments[i].fields.WorkBeadID]
	}
	sortScheduledContextAssessments(assessments)

	return assessments, blockedErr
}

// applyDispatchHold marks a context held when its work bead now carries a
// dispatch-hold label it was not explicitly queued over (hq-mw7902). Labels
// are re-read every tick, so a hold added after the context was queued still
// stops it. Held is not ready, and not a dispatch failure: no counter, no
// respawn. Only same-MR repair contexts (ResumeMR) are exempt: they keep
// their own hold rule (mqRepairHeld). Dependency resumes and every other
// context apply the shared predicate.
func applyDispatchHold(a *scheduledContextAssessment, cfg *capacity.SchedulerConfig) {
	if a == nil || !a.found || a.fields == nil || a.fields.ResumeMR != "" {
		return
	}
	if label := cfg.DispatchHoldLabel(a.info.Labels, a.fields.HoldOverrideLabels()); label != "" {
		a.held = label
		a.ready = false
	}
}

// pruneStaleHoldOverrides drops recorded hold overrides whose label is no
// longer on the work bead, so re-adding that hold stops the context again
// (hq-mw7902). Called only on the dispatch and hygiene write paths. Best
// effort: a failed write keeps the old override until the next tick.
func pruneStaleHoldOverrides(assessments []scheduledContextAssessment) {
	for i := range assessments {
		a := &assessments[i]
		if !a.found || a.fields == nil || a.fields.HoldOverride == "" || a.context.issue == nil {
			continue
		}
		pruned, changed := prunedHoldOverride(a.fields.HoldOverrideLabels(), a.info.Labels)
		if !changed {
			continue
		}
		a.fields.HoldOverride = pruned
		if err := beadsForContextRecord(a.context).UpdateSlingContextFields(a.context.issue.ID, a.fields); err != nil {
			fmt.Fprintf(os.Stderr, "%s could not prune hold override on %s: %v\n",
				style.Dim.Render("○"), a.context.issue.ID, err)
		}
	}
}

// prunedHoldOverride keeps the override labels still present on the bead.
func prunedHoldOverride(override, labels []string) (string, bool) {
	present := make(map[string]bool, len(labels))
	for _, l := range labels {
		present[l] = true
	}
	var kept []string
	for _, l := range override {
		if present[l] {
			kept = append(kept, l)
		}
	}
	return strings.Join(kept, ","), len(kept) != len(override)
}

// Count each preserved source once per prerequisite, including indirect chains.
// Cycles are bounded and never make an unready bead dispatchable.
func preservedPrerequisiteCounts(blockers map[string][]string, sources map[string]beadStatusInfo) map[string]int {
	counts := map[string]int{}
	for id, source := range sources {
		if source.Status != "blocked" || !strings.HasPrefix(source.Assignee, "hisn/polecats/") || capacity.IsMessagingBead(source.Labels) {
			continue
		}
		held := false
		for _, label := range source.Labels {
			if label == "needs-operator" || label == "needs-operator-rollout" {
				held = true
			}
		}
		if held {
			continue
		}
		seen := map[string]bool{id: true}
		pending := append([]string{}, blockers[id]...)
		for len(pending) > 0 {
			next := pending[0]
			pending = pending[1:]
			if seen[next] || !strings.HasPrefix(next, "hisn-") || strings.Contains(next, "-wisp-") {
				continue
			}
			seen[next] = true
			counts[next]++
			pending = append(pending, blockers[next]...)
		}
	}
	return counts
}

// sortScheduledContextAssessments orders the queue for dispatch and display:
// Priority remains authoritative. At equal priority finish submitted work,
// then resume preserved dependency work, before starting another fresh bead.
// Readiness, holds, pressure and capacity admission remain unchanged.
//
// hq-3zchm: a same-MR repair or rebase goes ahead of all new work, whatever
// its priority. It finishes work that is already submitted and holding a
// pending-MR slot; behind P1 new work, kasb repairs waited a median 1.2 h.
func sortScheduledContextAssessments(assessments []scheduledContextAssessment) {
	sort.SliceStable(assessments, func(i, j int) bool {
		a, b := assessments[i], assessments[j]
		aRepair := a.fields != nil && a.fields.ResumeMR != ""
		bRepair := b.fields != nil && b.fields.ResumeMR != ""
		if aRepair != bRepair {
			return aRepair
		}
		if a.info.Priority != b.info.Priority {
			return a.info.Priority < b.info.Priority
		}
		rank := func(row scheduledContextAssessment) int {
			if row.fields != nil && row.fields.TargetRig == "hisn" {
				if row.fields.ResumeMR != "" {
					return 0
				}
				if row.fields.ResumeDependency {
					return 1
				}
			}
			if row.fields != nil && row.fields.TargetRig == "hisn" && row.unblocksPreserved > 0 {
				return 2
			}
			return 3
		}
		if ar, br := rank(a), rank(b); ar != br {
			return ar < br
		}
		ae, be := "", ""
		if a.fields != nil {
			ae = a.fields.EnqueuedAt
		}
		if b.fields != nil {
			be = b.fields.EnqueuedAt
		}
		if ae != be {
			return ae < be
		}
		return a.context.issue.ID < b.context.issue.ID
	})
}

// getReadySlingContexts queries for sling context beads whose work beads are ready.
// This is a pure query — no destructive side effects. Call cleanupStaleContexts()
// before this function to handle invalid/stale contexts.
//
// Sling contexts are scanned from HQ and rig DBs. Work bead readiness is checked
// by source ID so context location and source readiness cannot diverge.
func getReadySlingContexts(townRoot string) ([]capacity.PendingBead, error) {
	assessments, blockedErr := assessScheduledContexts(townRoot)
	if blockedErr != nil {
		return nil, blockedErr
	}
	return readySlingContextsFromAssessments(assessments), nil
}

func readySlingContextsFromAssessments(assessments []scheduledContextAssessment) []capacity.PendingBead {
	var result []capacity.PendingBead
	for _, assessment := range assessments {
		if !assessment.ready {
			continue
		}
		workLabels := assessment.info.Labels
		if capacity.IsMessagingBead(workLabels) {
			fmt.Fprintf(os.Stderr, "%s dispatch_skip reason=messaging_label bead=%s labels=%v\n",
				style.Dim.Render("○"), assessment.fields.WorkBeadID, workLabels)
			continue
		}

		result = append(result, pendingBeadFromAssessment(assessment))
	}

	return result
}

func pendingBeadFromAssessment(assessment scheduledContextAssessment) capacity.PendingBead {
	return capacity.PendingBead{
		ID:              assessment.context.issue.ID,
		WorkBeadID:      assessment.fields.WorkBeadID,
		Title:           assessment.info.Title,
		TargetRig:       assessment.fields.TargetRig,
		Description:     assessment.context.issue.Description,
		Labels:          assessment.info.Labels,
		Context:         assessment.fields,
		ContextWorkDir:  assessment.context.workDir,
		ContextBeadsDir: assessment.context.beadsDir,
		Priority:        assessment.info.Priority,
		HasPriority:     assessment.found,
	}
}

// dispatchSingleBead dispatches one scheduled bead via executeSling.
// Context fields are already parsed (from PendingBead.Context).
// Returns the SlingResult (including PolecatName) on success.
func dispatchSingleBead(b capacity.PendingBead, townRoot, _ string) (*SlingResult, error) {
	if err := checkAndonDispatch(townRoot, b.TargetRig, b.WorkBeadID); err != nil {
		return nil, err
	}
	if b.Context == nil {
		return nil, fmt.Errorf("missing sling context for %s", b.ID)
	}
	if b.Context.IsRecovery() {
		return dispatchMQResume(townRoot, b.Context)
	}

	dp := capacity.ReconstructFromContext(b.Context)
	targetBeadsDir := filepath.Join(townRoot, ".beads")
	if dp.RigName != "" {
		resolved, ok := beads.ResolveRepoAliasBeadsDir(townRoot, dp.RigName)
		if !ok {
			return nil, fmt.Errorf("cannot resolve target rig %q beads database for %s", dp.RigName, b.WorkBeadID)
		}
		targetBeadsDir = resolved
	}
	params := SlingParams{
		BeadID:           dp.BeadID,
		RigName:          dp.RigName,
		FormulaName:      dp.FormulaName,
		Args:             dp.Args,
		Vars:             dp.Vars,
		Merge:            dp.Merge,
		BaseBranch:       dp.BaseBranch,
		ResumeBranch:     dp.ResumeBranch,
		NoMerge:          dp.NoMerge,
		ReviewOnly:       dp.ReviewOnly,
		Account:          dp.Account,
		Agent:            dp.Agent,
		HookRawBead:      dp.HookRawBead,
		Mode:             dp.Mode,
		FormulaFailFatal: true,
		CallerContext:    "scheduler-dispatch",
		NoConvoy:         true,
		NoBoot:           true,
		TownRoot:         townRoot,
		BeadsDir:         targetBeadsDir,
	}

	fmt.Printf("  Dispatching %s → %s...\n", b.WorkBeadID, b.TargetRig)
	result, err := executeSling(params)
	if err != nil {
		return nil, fmt.Errorf("sling failed: %w", err)
	}

	return result, nil
}

func validateDryRunDispatchPlan(townRoot string, plan capacity.DispatchPlan) capacity.DispatchPlan {
	if len(plan.ToDispatch) == 0 {
		return plan
	}
	validated := make([]capacity.PendingBead, 0, len(plan.ToDispatch))
	for _, b := range plan.ToDispatch {
		if err := validatePendingBeadForDispatch(townRoot, b, false); err != nil {
			fmt.Fprintf(os.Stderr, "%s dry-run_skip reason=validation bead=%s target_rig=%s: %v\n",
				style.Dim.Render("○"), b.WorkBeadID, b.TargetRig, err)
			plan.Skipped++
			continue
		}
		if _, err := getBeadInfoFromTownRoot(townRoot, b.WorkBeadID); err != nil {
			fmt.Fprintf(os.Stderr, "%s dry-run_skip reason=bead_lookup bead=%s target_rig=%s: %v\n",
				style.Dim.Render("○"), b.WorkBeadID, b.TargetRig, err)
			plan.Skipped++
			continue
		}
		if b.TargetRig != "" {
			if err := verifyBeadExistsInTargetRigDatabase(b.WorkBeadID, b.TargetRig, townRoot); err != nil {
				fmt.Fprintf(os.Stderr, "%s dry-run_skip reason=target_db bead=%s target_rig=%s: %v\n",
					style.Dim.Render("○"), b.WorkBeadID, b.TargetRig, err)
				plan.Skipped++
				continue
			}
		}
		validated = append(validated, b)
	}
	plan.ToDispatch = validated
	if len(plan.ToDispatch) == 0 && plan.Reason != "none" {
		plan.Reason = "validation"
	}
	return plan
}

func validatePendingBeadForDispatch(townRoot string, b capacity.PendingBead, escalate bool) error {
	if err := checkAndonDispatch(townRoot, b.TargetRig, b.WorkBeadID); err != nil {
		return err
	}
	// Cross-rig prefix guard (gt-el4). A bead whose ID prefix does not match the
	// target rig's registered prefix must not be dispatched — the polecat would
	// land in a rig DB that cannot resolve the bead and hang in prime.
	if b.TargetRig == "" {
		return nil
	}
	rigPath := filepath.Join(townRoot, b.TargetRig)
	rigPrefix := rigBeadsPrefix(townRoot, rigPath, b.TargetRig)
	if capacity.AcceptsPrefix(rigPrefix, b.WorkBeadID) {
		return nil
	}
	gotPrefix := capacity.BeadIDPrefix(b.WorkBeadID)
	fmt.Fprintf(os.Stderr,
		"%s dispatch_refused reason=cross_rig_prefix bead=%s target_rig=%s rig_prefix=%s bead_prefix=%s\n",
		style.Warning.Render("⚠"), b.WorkBeadID, b.TargetRig, rigPrefix, gotPrefix)
	if escalate && shouldFireCrossRigEscalation(b.TargetRig, gotPrefix, time.Now()) {
		fireCrossRigEscalation(b.TargetRig, gotPrefix, b.WorkBeadID)
	}
	return capacity.ErrCrossRigPrefix
}

// isDaemonDispatch returns true when dispatch is triggered by the daemon heartbeat.
func isDaemonDispatch() bool {
	return os.Getenv("GT_DAEMON") == "1"
}

// dispatchFailureDecay is how long a recorded dispatch failure counts toward
// the circuit breaker. Failures older than this are forgotten: the breaker
// exists to stop a bead that fails repeatedly *now*, not to accumulate
// unrelated incidents over days.
const dispatchFailureDecay = time.Hour

// infraEscalationOnce tracks sling contexts that have already reported an
// infrastructure dispatch failure, so a Dolt outage produces one line per
// context per process instead of one per tick.
var (
	infraEscalationMu   sync.Mutex
	infraEscalationSeen = map[string]bool{}
)

func shouldReportInfraFailure(contextID string) bool {
	infraEscalationMu.Lock()
	defer infraEscalationMu.Unlock()
	if infraEscalationSeen[contextID] {
		return false
	}
	infraEscalationSeen[contextID] = true
	return true
}

// resetInfraEscalationStateForTest clears the once-per-context report map.
func resetInfraEscalationStateForTest() {
	infraEscalationMu.Lock()
	defer infraEscalationMu.Unlock()
	infraEscalationSeen = map[string]bool{}
}

// decayDispatchFailures zeroes a stale failure counter. Returns true when the
// counter was reset.
func decayDispatchFailures(fields *capacity.SlingContextFields, now time.Time) bool {
	if fields == nil || fields.DispatchFailures == 0 || fields.LastFailureAt == "" {
		return false
	}
	last, err := time.Parse(time.RFC3339, fields.LastFailureAt)
	if err != nil {
		return false
	}
	if now.Sub(last) < dispatchFailureDecay {
		return false
	}
	fields.DispatchFailures = 0
	fields.LastFailure = ""
	fields.LastFailureAt = ""
	return true
}

// recordDispatchFailure increments the dispatch failure counter on the sling
// context bead — but only for failures the bead itself is responsible for.
//
// A respawn-limit refusal, a capacity/directory-cap refusal, or a bd/Dolt
// transport error says nothing about the work. Counting those closed the
// context as "circuit-broken" after three ticks and the bead silently left
// the queue; the fix for a respawn limit is `gt sling respawn-reset`, and the
// fix for a Dolt hiccup is to wait.
func recordDispatchFailure(townBeads *beads.Beads, b capacity.PendingBead, dispatchErr error) {
	if b.Context == nil {
		return
	}

	class := classifyDispatchFailure(dispatchErr)
	if !class.countsTowardCircuitBreaker() {
		if shouldReportInfraFailure(b.ID) {
			fmt.Printf("  %s Dispatch of %s deferred (%s, not counted against the circuit breaker): %v\n",
				style.Warning.Render("⚠"), b.WorkBeadID, class, dispatchErr)
			if class == dispatchFailureRespawnLimit {
				fmt.Printf("      Reset with: gt sling respawn-reset %s\n", b.WorkBeadID)
			}
		}
		return
	}

	// Decay before counting: three failures an hour apart are three
	// incidents, not a broken bead.
	decayDispatchFailures(b.Context, time.Now())

	b.Context.DispatchFailures++
	b.Context.LastFailure = dispatchErr.Error()
	b.Context.LastFailureAt = time.Now().UTC().Format(time.RFC3339)

	if err := townBeads.UpdateSlingContextFields(b.ID, b.Context); err != nil {
		fmt.Printf("  %s Failed to record dispatch failure for %s: %v\n",
			style.Warning.Render("⚠"), b.ID, err)
	}

	if b.Context.DispatchFailures >= maxDispatchFailures {
		if err := townBeads.CloseSlingContext(b.ID, "circuit-broken"); err != nil {
			fmt.Printf("  %s Failed to close circuit-broken context %s: %v\n",
				style.Warning.Render("⚠"), b.ID, err)
		}
		fmt.Printf("  %s Context %s (work: %s) failed %d times, circuit-broken\n",
			style.Warning.Render("⚠"), b.ID, b.WorkBeadID, b.Context.DispatchFailures)
	}
}

// listAllSlingContexts returns all open sling context beads across all rig
// beads dirs. Sling contexts are created in the target rig's beads dir
// (GH#3468), so we scan HQ plus all rig dirs.
// Used by scheduler list/status/clear, cleanupStaleContexts, and areScheduled.
// Does NOT filter by readiness or circuit breaker.
//
// Deduplicates by context ID: different search dirs can resolve to the same
// underlying beads DB (e.g., when a rig's top-level .beads is a redirect to
// mayor/rig/.beads), and both paths would otherwise return the same contexts.
func listAllSlingContexts(townRoot string) ([]*beads.Issue, error) {
	records, err := listAllSlingContextRecords(townRoot)
	if err != nil {
		return nil, err
	}
	all := make([]*beads.Issue, 0, len(records))
	for _, rec := range records {
		all = append(all, rec.issue)
	}
	return all, nil
}

func listAllSlingContextRecords(townRoot string) ([]slingContextRecord, error) {
	var records []slingContextRecord
	seen := make(map[string]bool)
	dirs, err := beadsSearchDirs(townRoot)
	if err != nil {
		return nil, err
	}
	for _, dir := range dirs {
		beadsDir := beads.ResolveBeadsDir(dir)
		b := beads.NewWithBeadsDir(dir, beadsDir)
		contexts, err := b.ListOpenSlingContexts()
		if err != nil {
			return nil, fmt.Errorf("listing sling contexts in %s: %w", beadsDir, err)
		}
		for _, ctx := range contexts {
			key := beadsDir + "\x00" + ctx.ID
			if seen[key] {
				continue
			}
			seen[key] = true
			records = append(records, slingContextRecord{issue: ctx, workDir: dir, beadsDir: beadsDir})
		}
	}
	return records, nil
}

// blockedWorkQuery runs bd blocked for one database, scoped to scopeIDs: all queued IDs
// (kasb-uf8jk), not only those routed to beadsDir.
type blockedWorkQuery func(beadsDir string, scopeIDs []string) ([]byte, error)

// rigParkedOrDockedFn reports whether a rig takes no work. Injected for tests.
var rigParkedOrDockedFn = IsRigParkedOrDocked

// scheduledRigHolds returns target rig -> "rig parked"/"rig docked" for every
// held rig among the candidates, checking each rig once.
func scheduledRigHolds(townRoot string, candidates []scheduledContextAssessment) map[string]string {
	holds := map[string]string{}
	checked := map[string]bool{}
	for _, c := range candidates {
		rig := c.fields.TargetRig
		if checked[rig] {
			continue
		}
		checked[rig] = true
		if held, reason := rigParkedOrDockedFn(townRoot, rig); held {
			if reason == "" {
				reason = "parked"
			}
			holds[rig] = "rig " + reason
		}
	}
	return holds
}

// blockedQueryConcurrency caps concurrent per-database bd blocked scans.
const blockedQueryConcurrency = 4

// blockedWorkQueryFn is the blocked query assessScheduledContexts uses.
// Injected for tests.
var blockedWorkQueryFn blockedWorkQuery = runBlockedWorkQuery

// foundWorkBeadIDs returns the IDs present in info, preserving order.
func foundWorkBeadIDs(ids []string, info map[string]beadStatusInfo) []string {
	found := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, ok := info[id]; ok {
			found = append(found, id)
		}
	}
	return found
}

func runBlockedWorkQuery(beadsDir string, ids []string) ([]byte, error) {
	// Use Beads wrapper to get proper BEADS_DIR resolution, --allow-stale,
	// and BEADS_DOLT_PORT translation.
	b := beads.NewWithBeadsDir(filepath.Dir(beadsDir), beadsDir)
	if args, ok := scopedBlockedArgs(ids); ok {
		out, err := b.Run(args...)
		if !isUnknownBlockedIDFlag(err) {
			return out, err
		}
		// A bd without --id (older binary, or after a rollback): the full scan below.
	}
	return b.Run("blocked", "--json")
}

// scopedBlockedArgs scopes `bd blocked` to the queued work-bead IDs (kasb-uf8jk). The
// whole-database scan took 19-31 s and 17.7 MB on the live kasb town (30 Nov 2026), which
// made scheduler dispatch fail with "all bd blocked queries failed". For those IDs the
// scoped result equals the full one filtered, and nothing but preservedPrerequisiteCounts
// reads entries beyond them. That ranking only counts Hisn sources and walks only hisn-
// blockers, so a database queried for any hisn- ID keeps the full scan.
//
// Each ID goes in its own --id. Our patched bd (installed-bd-20261130T0413Z) splits a
// comma-joined value, but upstream `bd blocked --id` is exact (beads PR 8670): a joined
// value matches nothing (or, once refused, errors without the unknown-flag fallback), and
// the scheduler would read "none blocked" and dispatch blocked beads. A repeated flag means
// the same set to both. Blank IDs are dropped: upstream refuses an empty --id value.
func scopedBlockedArgs(ids []string) ([]string, bool) {
	args := []string{"blocked", "--json"}
	for _, id := range ids {
		if strings.HasPrefix(id, "hisn-") {
			return nil, false
		}
		if strings.TrimSpace(id) == "" {
			continue
		}
		args = append(args, "--id", strings.TrimSpace(id))
	}
	if len(args) == 2 {
		return nil, false
	}
	return args, true
}

// isUnknownBlockedIDFlag recognises a bd that predates `bd blocked --id`. ZFC exception:
// a capability fallback only, never a routing or readiness decision.
func isUnknownBlockedIDFlag(err error) bool {
	return err != nil && strings.Contains(err.Error(), "unknown flag: --id")
}

func listBlockedWorkBeadIDStates(townRoot string, workBeadIDs []string) (map[string]bool, map[string]bool, error) {
	return listBlockedWorkBeadIDStatesWithRunner(townRoot, workBeadIDs, runBlockedWorkQuery)
}

func listBlockedWorkBeadIDStatesWithRunner(townRoot string, workBeadIDs []string, query blockedWorkQuery) (map[string]bool, map[string]bool, error) {
	blockers, blockedUnknownIDs, err := listBlockedWorkBeadBlockersWithRunner(townRoot, workBeadIDs, query)
	blockedIDs := make(map[string]bool, len(blockers))
	for id := range blockers {
		blockedIDs[id] = true
	}
	return blockedIDs, blockedUnknownIDs, err
}

// listBlockedWorkBeadBlockersWithRunner returns, for each blocked work bead,
// the IDs that block it. The blocker list is what lets `gt scheduler list`
// name the blocker and lets the orphan-wisp sweep recognise a molecule wisp
// as the only thing in the way.
func listBlockedWorkBeadBlockersWithRunner(townRoot string, workBeadIDs []string, query blockedWorkQuery) (map[string][]string, map[string]bool, error) {
	blockers, _, blockedUnknownIDs, err := listBlockedWorkBeadBlockersAndSourcesWithRunner(townRoot, workBeadIDs, query)
	return blockers, blockedUnknownIDs, err
}

// listBlockedWorkBeadBlockersAndSourcesWithRunner returns one consistent
// blocked-work snapshot. bd blocked already includes the fields needed to rank
// preserved sources, so callers must not re-read every returned ID with bd
// show. A busy rig can contain hundreds of unrelated blocked records and wisps;
// that N+1 fallback previously turned scheduler status/list into multi-minute
// commands even while direct Dolt reads were healthy.
func listBlockedWorkBeadBlockersAndSourcesWithRunner(townRoot string, workBeadIDs []string, query blockedWorkQuery) (map[string][]string, map[string]beadStatusInfo, map[string]bool, error) {
	blockers := make(map[string][]string)
	sources := make(map[string]beadStatusInfo)
	blockedUnknownIDs := make(map[string]bool)
	idsByBeadsDir := groupBeadIDsByResolvedBeadsDir(townRoot, workBeadIDs)
	failCount := 0
	var lastErr error
	// Scan databases concurrently (bounded), then merge in sorted order so
	// the result does not depend on scheduling or map iteration.
	beadsDirs := make([]string, 0, len(idsByBeadsDir))
	for beadsDir := range idsByBeadsDir {
		beadsDirs = append(beadsDirs, beadsDir)
	}
	sort.Strings(beadsDirs)
	// Every scanned database is asked about ALL queued IDs, not only those routed to it:
	// a bead found through the routed fallback can live in another database, and the old
	// whole-database scan caught it there. With --id this stays a cheap, scoped query, and
	// the result over the queued IDs is exactly what the full scans gave (kasb-uf8jk review).
	allIDs := make([]string, 0, len(workBeadIDs))
	seenID := make(map[string]bool, len(workBeadIDs))
	for _, id := range workBeadIDs {
		if id != "" && !seenID[id] {
			seenID[id] = true
			allIDs = append(allIDs, id)
		}
	}
	outs := make([][]byte, len(beadsDirs))
	errs := make([]error, len(beadsDirs))
	var wg sync.WaitGroup
	sem := make(chan struct{}, blockedQueryConcurrency)
	for i, beadsDir := range beadsDirs {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, beadsDir string) {
			defer wg.Done()
			defer func() { <-sem }()
			outs[i], errs[i] = query(beadsDir, allIDs)
		}(i, beadsDir)
	}
	wg.Wait()
	for i, beadsDir := range beadsDirs {
		groupedIDs := idsByBeadsDir[beadsDir]
		blockedOut, err := outs[i], errs[i]
		if err != nil {
			failCount++
			lastErr = err
			markBlockedUnknown(blockedUnknownIDs, groupedIDs)
			fmt.Fprintf(os.Stderr, "%s Warning: bd blocked failed for %s: %v\n",
				style.Dim.Render("⚠"), filepath.Dir(beadsDir), err)
			continue
		}
		var blockedBeads []struct {
			ID        string   `json:"id"`
			Status    string   `json:"status"`
			Title     string   `json:"title"`
			Labels    []string `json:"labels"`
			Assignee  string   `json:"assignee"`
			Priority  int      `json:"priority"`
			CreatedAt string   `json:"created_at"`
			BlockedBy []string `json:"blocked_by"`
		}
		if err := json.Unmarshal(blockedOut, &blockedBeads); err != nil {
			failCount++
			lastErr = err
			markBlockedUnknown(blockedUnknownIDs, groupedIDs)
			fmt.Fprintf(os.Stderr, "%s Warning: parsing bd blocked failed for %s: %v\n",
				style.Dim.Render("⚠"), filepath.Dir(beadsDir), err)
			continue
		}
		for _, b := range blockedBeads {
			if _, seen := blockers[b.ID]; !seen {
				blockers[b.ID] = b.BlockedBy
				sources[b.ID] = beadStatusInfo{
					Status:    b.Status,
					Title:     b.Title,
					Labels:    b.Labels,
					Assignee:  b.Assignee,
					Priority:  b.Priority,
					CreatedAt: b.CreatedAt,
				}
			}
		}
	}
	if failCount == len(idsByBeadsDir) && failCount > 0 {
		return blockers, sources, blockedUnknownIDs, fmt.Errorf("all %d bd blocked queries failed (last: %w)", failCount, lastErr)
	}
	return blockers, sources, blockedUnknownIDs, nil
}

func markBlockedUnknown(blockedUnknownIDs map[string]bool, ids []string) {
	for _, id := range ids {
		if id != "" {
			blockedUnknownIDs[id] = true
		}
	}
}

func isScheduledWorkBeadReady(workBeadID string, info beadStatusInfo, found bool, blockedWorkIDs, blockedUnknownIDs map[string]bool) bool {
	if !found || blockedWorkIDs[workBeadID] || blockedUnknownIDs[workBeadID] {
		return false
	}
	// A task can be split after it was queued. Re-check its current disposition
	// so an old context cannot dispatch the tracking parent alongside its leaves.
	for _, label := range info.Labels {
		if label == "backlog-container" {
			return false
		}
	}
	if info.Status == "open" {
		return true
	}
	// An in_progress bead with nobody on it is not work in flight — it is a
	// stall. cleanupStaleContexts deliberately keeps such contexts open
	// (the polecat may still be alive), so without this the context sat in
	// the queue as "scheduled, 0 ready" forever after a Mayor claim, a
	// `bd update --claim`, or a polecat that died mid-bead.
	if info.Status == "in_progress" {
		// close_on_merge holds a submitted bead as in_progress + unassigned +
		// awaiting-merge:<mr> until the Refinery lands it. That is work in
		// flight, not a stall: never re-dispatch it while the MR is pending.
		for _, l := range info.Labels {
			if strings.HasPrefix(l, beads.AwaitingMergeLabelPrefix) {
				return false
			}
		}
		assignee := strings.TrimSpace(info.Assignee)
		if assignee == "" {
			return true
		}
		return isHookedAgentDeadFn(assignee)
	}
	return false
}
