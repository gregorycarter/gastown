package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/config"
	"github.com/steveyegge/gastown/internal/scheduler/capacity"
	"github.com/steveyegge/gastown/internal/session"
	"github.com/steveyegge/gastown/internal/style"
	"github.com/steveyegge/gastown/internal/tmux"
	"github.com/steveyegge/gastown/internal/workspace"
)

var (
	schedulerStatusJSON      bool
	schedulerListJSON        bool
	schedulerClearBead       string
	schedulerRunBatch        int
	schedulerRunDryRun       bool
	schedulerRunCleanupOnly  bool
	schedulerRunRecoveryOnly bool
	schedulerRunAdmitLabels  []string
)

var schedulerCmd = &cobra.Command{
	Use:     "scheduler",
	GroupID: GroupWork,
	Short:   "Manage dispatch scheduler",
	Long: `Manage the capacity-controlled dispatch scheduler.

Subcommands:
  gt scheduler status    # Show scheduler state
  gt scheduler list      # List all scheduled beads
  gt scheduler run       # Manual dispatch trigger
  gt scheduler feed      # Top the queue up from bd ready
  gt scheduler pause     # Pause dispatch
  gt scheduler resume    # Resume dispatch
  gt scheduler clear     # Remove beads from scheduler

Config:
  gt config set scheduler.max_polecats 5    # Enable deferred dispatch
  gt config set scheduler.max_polecats -1   # Direct dispatch (default)`,
	RunE: requireSubcommand,
}

var schedulerStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "Show scheduler state: pending, capacity, active polecats",
	RunE:  runSchedulerStatus,
}

var schedulerListCmd = &cobra.Command{
	Use:   "list",
	Short: "List all scheduled beads with titles, rig, blocked status",
	RunE:  runSchedulerList,
}

var schedulerPauseCmd = &cobra.Command{
	Use:   "pause",
	Short: "Pause all scheduler dispatch (town-wide)",
	RunE:  runSchedulerPause,
}

var schedulerResumeCmd = &cobra.Command{
	Use:   "resume",
	Short: "Resume scheduler dispatch",
	RunE:  runSchedulerResume,
}

var schedulerClearCmd = &cobra.Command{
	Use:   "clear",
	Short: "Remove beads from the scheduler",
	Long: `Remove beads from the scheduler by closing sling context beads.

Without --bead, removes ALL beads from the scheduler.
With --bead, removes only the specified bead.`,
	RunE: runSchedulerClear,
}

var schedulerRunCmd = &cobra.Command{
	Use:   "run",
	Short: "Manually trigger scheduler dispatch",
	Long: `Manually trigger dispatch of scheduled work.

This dispatches scheduled beads using the same logic as the daemon heartbeat,
but can be run ad-hoc. Useful for testing or when the daemon is not running.

  gt scheduler run                  # Dispatch using config defaults
  gt scheduler run --batch 5        # Dispatch up to 5
  gt scheduler run --dry-run        # Preview what would dispatch
  gt scheduler run --cleanup-only   # Queue hygiene only, no dispatch

--cleanup-only runs the cleanup half of a tick and dispatches nothing:
closes stale and circuit-broken sling contexts, expires admission
reservations past their TTL, and closes orphaned mol-polecat-work wisps
whose polecat session is gone. The daemon calls this when the pressure
gate defers dispatch, so a saturated host does not also freeze queue
hygiene. Safe to run at any time; combine with --dry-run to preview.`,
	RunE: runSchedulerRun,
}

func init() {
	// Status flags
	schedulerStatusCmd.Flags().BoolVar(&schedulerStatusJSON, "json", false, "Output as JSON")
	schedulerStatusCmd.Flags().BoolVar(&schedulerStatusFresh, "fresh", false, "Bypass the ~30s shared snapshot cache and recompute (also: GT_SCHEDULER_STATUS_FRESH)")
	schedulerListCmd.Flags().BoolVar(&schedulerStatusFresh, "fresh", false, "Bypass the ~30s shared snapshot cache and recompute (also: GT_SCHEDULER_STATUS_FRESH)")

	// List flags
	schedulerListCmd.Flags().BoolVar(&schedulerListJSON, "json", false, "Output as JSON")

	// Clear flags
	schedulerClearCmd.Flags().StringVar(&schedulerClearBead, "bead", "", "Remove specific bead from scheduler")

	// Run flags
	schedulerRunCmd.Flags().IntVar(&schedulerRunBatch, "batch", 0, "Override batch size (0 = use config)")
	schedulerRunCmd.Flags().BoolVar(&schedulerRunDryRun, "dry-run", false, "Preview what would dispatch")
	schedulerRunCmd.Flags().BoolVar(&schedulerRunCleanupOnly, "cleanup-only", false, "Run queue hygiene (stale contexts, reservation TTL, orphaned wisps) without dispatching")
	schedulerRunCmd.Flags().BoolVar(&schedulerRunRecoveryOnly, "recovery-only", false, "Dispatch only same-worker recovery contexts (MR/dependency resume); used by the daemon under host pressure")
	schedulerRunCmd.Flags().StringSliceVar(&schedulerRunAdmitLabels, "admit-labels", nil, "Additional work-bead labels to admit during --recovery-only (used by the daemon under CPU-only pressure for lightweight work such as marketing/docs)")

	// Feed flags
	schedulerFeedCmd.Flags().IntVar(&schedulerFeedFloor, "floor", 0, "Override scheduler.queue_floor for this run")
	schedulerFeedCmd.Flags().BoolVar(&schedulerFeedDryRun, "dry-run", false, "Print what would be enqueued; change nothing")

	// Build command tree (flat — no intermediary "capacity" level)
	schedulerCmd.AddCommand(schedulerStatusCmd)
	schedulerCmd.AddCommand(schedulerListCmd)
	schedulerCmd.AddCommand(schedulerPauseCmd)
	schedulerCmd.AddCommand(schedulerResumeCmd)
	schedulerCmd.AddCommand(schedulerClearCmd)
	schedulerCmd.AddCommand(schedulerRunCmd)
	schedulerCmd.AddCommand(schedulerFeedCmd)

	rootCmd.AddCommand(schedulerCmd)
}

// scheduledBeadInfo holds info about a scheduled bead for display.
type scheduledBeadInfo struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	Status    string `json:"status"`
	TargetRig string `json:"target_rig"`
	Blocked   bool   `json:"blocked,omitempty"`
	// Reason explains why a blocked row is not dispatchable:
	// "blocked-by <ids>", "status=<s> assignee=<a>", or "respawn-limit".
	Reason string `json:"reason,omitempty"`
}

func runSchedulerStatus(cmd *cobra.Command, args []string) error {
	townRoot, err := workspace.FindFromCwdOrError()
	if err != nil {
		return err
	}

	// kasb-y3hty: the expensive snapshot (queue + capacity) is shared across the
	// observer callers (status, list, rig_snapshot, pre-pass, board) via a short
	// .runtime cache. The daemon's dispatch path never reads this; it is fresh.
	snap, err := schedulerStatusSnapshotFor(townRoot)
	if err != nil {
		return fmt.Errorf("scheduler status: %w", err)
	}
	// schedulerCfg is only needed for the per-rig WIP limit labels below; it is a
	// cheap local config read, not part of the cached snapshot.
	schedulerCfg, err := loadSchedulerConfig(townRoot)
	if err != nil {
		return err
	}
	capacitySnapshot := snap.Capacity
	wipCapped := snap.WIPCapped
	scheduled := snap.Scheduled

	if schedulerStatusJSON {
		out := struct {
			Paused         bool                    `json:"paused"`
			PausedBy       string                  `json:"paused_by,omitempty"`
			ScheduledTotal int                     `json:"queued_total"`
			ScheduledReady int                     `json:"queued_ready"`
			ActivePolecats int                     `json:"active_polecats"`
			Capacity       polecatCapacitySnapshot `json:"capacity"`
			LastDispatchAt string                  `json:"last_dispatch_at,omitempty"`
			WIPCapped      map[string]string       `json:"wip_capped,omitempty"`
			Beads          []scheduledBeadInfo     `json:"beads"`
		}{
			WIPCapped:      wipCapped,
			Paused:         snap.Paused,
			PausedBy:       snap.PausedBy,
			ScheduledTotal: len(scheduled),
			ActivePolecats: capacitySnapshot.ActiveSessions,
			Capacity:       capacitySnapshot,
			LastDispatchAt: snap.LastDispatchAt,
			Beads:          scheduled,
		}
		for _, b := range scheduled {
			if !b.Blocked {
				out.ScheduledReady++
			}
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}

	readyCount := 0
	for _, b := range scheduled {
		if !b.Blocked {
			readyCount++
		}
	}

	fmt.Printf("%s\n\n", style.Bold.Render("Scheduler Status"))
	if snap.Paused {
		fmt.Printf("  State:    %s (by %s)\n", style.Warning.Render("PAUSED"), snap.PausedBy)
	} else {
		fmt.Printf("  State:    active\n")
	}
	fmt.Printf("  Scheduled: %d total, %d ready\n", len(scheduled), readyCount)
	fmt.Printf("  Active:    %d polecats\n", capacitySnapshot.ActiveSessions)
	if capacitySnapshot.Max > 0 {
		fmt.Printf("  Capacity:  %d free of %d (working: %d, recovery: %d, reservations: %d, reusable idle: %d, pending MR: %d)\n",
			capacitySnapshot.Free,
			capacitySnapshot.Max,
			capacitySnapshot.Working,
			capacitySnapshot.RecoveryBlocked,
			capacitySnapshot.Reservations,
			capacitySnapshot.ReusableIdle,
			capacitySnapshot.PendingMR,
		)
	} else {
		fmt.Printf("  Capacity:  direct dispatch (scheduler.max_polecats=%d)\n", capacitySnapshot.Max)
	}
	if rigs := capacitySnapshot.wipRigs(); len(rigs) > 0 {
		for _, rig := range rigs {
			limit := schedulerCfg.GetMaxPendingMRs(rig)
			limitStr, backstopStr := "off", "off"
			if limit > 0 {
				limitStr = strconv.Itoa(limit)
				if backstop := schedulerCfg.GetMaxOpenMRs(rig); backstop > 0 {
					backstopStr = strconv.Itoa(backstop)
				}
			}
			// Keeps the "WIP <rig>: N pending MR(s), cap N" prefix that patrol scripts parse.
			line := fmt.Sprintf("  WIP %s: %d pending MR(s), cap %s (lander-eligible only); %d open incl. held, backstop %s",
				rig, capacitySnapshot.PendingMRByRig[rig], limitStr, capacitySnapshot.OpenMRByRig[rig], backstopStr)
			if reason, ok := wipCapped[rig]; ok {
				line += " — " + style.Warning.Render("new work deferred ("+reason+")")
			}
			fmt.Println(line)
		}
	}
	if snap.LastDispatchAt != "" {
		fmt.Printf("  Last dispatch: %s (%d beads)\n", snap.LastDispatchAt, snap.LastDispatchCount)
	}

	return nil
}

// wipCappedRigs returns rig -> wip-cap reason for every rig at its cap.
func wipCappedRigs(wip capacity.WIPCap, snapshot polecatCapacitySnapshot) map[string]string {
	capped := map[string]string{}
	for _, rig := range snapshot.wipRigs() {
		if reason := wip.RigReason(rig); reason != "" {
			capped[rig] = reason
		}
	}
	if len(capped) == 0 {
		return nil
	}
	return capped
}

func runSchedulerList(cmd *cobra.Command, args []string) error {
	townRoot, err := workspace.FindFromCwdOrError()
	if err != nil {
		return err
	}

	// kasb-y3hty: share the short-cached snapshot with `status` and the other
	// observer callers (the WIP annotation is still best effort inside it).
	snap, err := schedulerStatusSnapshotFor(townRoot)
	if err != nil {
		return fmt.Errorf("scheduler list: %w", err)
	}
	scheduled := snap.Scheduled

	if schedulerListJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(scheduled)
	}

	if len(scheduled) == 0 {
		fmt.Println("No beads scheduled.")
		fmt.Println("Enable deferred dispatch with: gt config set scheduler.max_polecats <N>")
		return nil
	}

	byRig := make(map[string][]scheduledBeadInfo)
	for _, b := range scheduled {
		byRig[b.TargetRig] = append(byRig[b.TargetRig], b)
	}

	fmt.Printf("%s (%d beads)\n\n", style.Bold.Render("Scheduled Work"), len(scheduled))
	for rig, beads := range byRig {
		fmt.Printf("  %s (%d):\n", style.Bold.Render(rig), len(beads))
		for _, b := range beads {
			indicator := "○"
			if b.Blocked {
				indicator = "⏸"
			}
			fmt.Printf("    %s %s: %s\n", indicator, b.ID, b.Title)
			if b.Blocked && b.Reason != "" {
				fmt.Printf("        %s %s\n", style.Dim.Render("why:"), b.Reason)
			}
		}
		fmt.Println()
	}

	return nil
}

func runSchedulerPause(cmd *cobra.Command, args []string) error {
	townRoot, err := workspace.FindFromCwdOrError()
	if err != nil {
		return err
	}

	state, err := capacity.LoadState(townRoot)
	if err != nil {
		return fmt.Errorf("loading scheduler state: %w", err)
	}

	if state.Paused {
		fmt.Printf("%s Scheduler is already paused (by %s)\n", style.Dim.Render("○"), state.PausedBy)
		return nil
	}

	actor := detectActor()
	state.SetPaused(actor)
	if err := capacity.SaveState(townRoot, state); err != nil {
		return fmt.Errorf("saving scheduler state: %w", err)
	}

	fmt.Printf("%s Scheduler paused\n", style.Bold.Render("⏸"))
	return nil
}

func runSchedulerResume(cmd *cobra.Command, args []string) error {
	townRoot, err := workspace.FindFromCwdOrError()
	if err != nil {
		return err
	}

	state, err := capacity.LoadState(townRoot)
	if err != nil {
		return fmt.Errorf("loading scheduler state: %w", err)
	}

	if !state.Paused {
		fmt.Printf("%s Scheduler is not paused\n", style.Dim.Render("○"))
		return nil
	}

	state.SetResumed()
	if err := capacity.SaveState(townRoot, state); err != nil {
		return fmt.Errorf("saving scheduler state: %w", err)
	}

	fmt.Printf("%s Scheduler resumed\n", style.Bold.Render("▶"))
	return nil
}

func runSchedulerClear(cmd *cobra.Command, args []string) error {
	townRoot, err := workspace.FindFromCwdOrError()
	if err != nil {
		return err
	}

	// kasb-y3hty: clearing changes the queue; drop the shared status cache.
	defer invalidateSchedulerStatusCache(townRoot)

	if schedulerClearBead != "" {
		// Close ALL sling contexts for this specific work bead (there may be
		// duplicates if concurrent scheduleBead calls raced past idempotency).
		// Scan all rig dirs since contexts live in target rig beads. (GH#3468)
		contexts, err := listAllSlingContextRecords(townRoot)
		if err != nil {
			return fmt.Errorf("listing sling contexts: %w", err)
		}

		closed := 0
		for _, ctx := range contexts {
			fields := beads.ParseSlingContextFields(ctx.issue.Description)
			if fields != nil && fields.WorkBeadID == schedulerClearBead {
				if err := beadsForContextRecord(ctx).CloseSlingContext(ctx.issue.ID, "cleared"); err != nil {
					fmt.Printf("  %s Could not close context %s: %v\n", style.Dim.Render("Warning:"), ctx.issue.ID, err)
					continue
				}
				closed++
			}
		}

		if closed == 0 {
			fmt.Printf("%s No sling context found for %s\n", style.Dim.Render("○"), schedulerClearBead)
		} else {
			fmt.Printf("%s Removed %s from scheduler (closed %d context(s))\n",
				style.Bold.Render("✓"), schedulerClearBead, closed)
		}
		return nil
	}

	// Close all open sling contexts across all dirs
	allContexts, err := listAllSlingContextRecords(townRoot)
	if err != nil {
		return fmt.Errorf("listing sling contexts: %w", err)
	}

	if len(allContexts) == 0 {
		fmt.Println("Scheduler is already empty.")
		return nil
	}

	cleared := 0
	for _, ctx := range allContexts {
		if err := beadsForContextRecord(ctx).CloseSlingContext(ctx.issue.ID, "cleared"); err != nil {
			fmt.Printf("  %s Could not close context %s: %v\n", style.Dim.Render("Warning:"), ctx.issue.ID, err)
			continue
		}
		cleared++
	}

	fmt.Printf("%s Cleared %d context bead(s) from scheduler\n", style.Bold.Render("✓"), cleared)
	return nil
}

func runSchedulerRun(cmd *cobra.Command, args []string) error {
	townRoot, err := workspace.FindFromCwdOrError()
	if err != nil {
		return err
	}

	// kasb-y3hty: a dispatch changes the queue; drop the shared status cache so
	// the next reader recomputes. The dispatch itself never reads the cache.
	defer invalidateSchedulerStatusCache(townRoot)

	if schedulerRunCleanupOnly {
		return runSchedulerQueueHygiene(townRoot, schedulerRunDryRun)
	}

	if schedulerRunRecoveryOnly {
		_, err = dispatchScheduledWorkRecovery(townRoot, detectActor(), schedulerRunBatch, schedulerRunDryRun, schedulerRunAdmitLabels)
		return err
	}
	_, err = dispatchScheduledWork(townRoot, detectActor(), schedulerRunBatch, schedulerRunDryRun)
	return err
}

// listScheduledBeads returns info about all scheduled beads for display.
// Reconciles sling context beads with work bead readiness to mark blocked status.
// Uses batch fetch for work bead info to avoid N+1 subprocess spawns.
func listScheduledBeads(townRoot string) ([]scheduledBeadInfo, error) {
	return listScheduledBeadsWithWIP(townRoot, nil)
}

// listScheduledBeadsWithWIP is listScheduledBeads with ready rows that the
// WIP cap holds back shown as paused ("why: wip-cap: ..."). nil wip skips it.
func listScheduledBeadsWithWIP(townRoot string, wip *capacity.WIPCap) ([]scheduledBeadInfo, error) {
	assessments, err := assessScheduledContexts(townRoot)
	if err != nil {
		return nil, err
	}
	annotateRespawnLimit(assessments, schedulerRespawnHold(townRoot))
	annotateAndon(assessments, townRoot)
	if wip != nil {
		annotateWIPCap(assessments, *wip)
	}
	return scheduledBeadInfosFromAssessments(assessments), nil
}

func scheduledBeadInfosFromAssessments(assessments []scheduledContextAssessment) []scheduledBeadInfo {
	var result []scheduledBeadInfo
	for _, assessment := range assessments {
		bead, ok := scheduledBeadInfoFromWork(assessment.context.issue.Title, assessment.fields, assessment.info, assessment.found, assessment.ready)
		if !ok {
			continue
		}
		bead.Reason = assessment.pauseReason()
		if assessment.wipDeferred != "" || assessment.respawnLimited != "" || assessment.andonHold != "" {
			bead.Blocked = true
		}
		result = append(result, bead)
	}

	return result
}

func scheduledBeadInfoFromWork(ctxTitle string, fields *capacity.SlingContextFields, info beadStatusInfo, found, ready bool) (scheduledBeadInfo, bool) {
	if fields == nil {
		return scheduledBeadInfo{}, false
	}
	title := ctxTitle
	status := "open"
	if found {
		title = info.Title
		status = info.Status
		if status == string(beads.IssueStatusHooked) || status == "closed" || status == "tombstone" {
			return scheduledBeadInfo{}, false
		}
	}
	return scheduledBeadInfo{
		ID:        fields.WorkBeadID,
		Title:     title,
		Status:    status,
		TargetRig: fields.TargetRig,
		Blocked:   !ready,
	}, true
}

// beadsSearchDirs returns directories to scan for scheduled beads:
// the town root plus registered rigs. Orphan/test databases are not rigs.
func beadsSearchDirs(townRoot string) ([]string, error) {
	registered, err := config.LoadRigsConfig(filepath.Join(townRoot, "mayor", "rigs.json"))
	if err != nil {
		return nil, fmt.Errorf("loading scheduler rig registry: %w", err)
	}
	dirs := []string{townRoot}
	seen := map[string]bool{townRoot: true}
	entries, err := os.ReadDir(townRoot)
	if err != nil {
		return nil, fmt.Errorf("discovering scheduler beads search dirs: %w", err)
	}
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") || e.Name() == "mayor" || e.Name() == "settings" {
			continue
		}
		if _, ok := registered.Rigs[e.Name()]; !ok {
			continue
		}
		rigDir := filepath.Join(townRoot, e.Name())
		beadsDir := filepath.Join(rigDir, ".beads")
		if _, err := os.Stat(beadsDir); err == nil && !seen[rigDir] {
			dirs = append(dirs, rigDir)
			seen[rigDir] = true
		}
		mayorRigDir := filepath.Join(rigDir, "mayor", "rig")
		mayorBeadsDir := filepath.Join(mayorRigDir, ".beads")
		if _, err := os.Stat(mayorBeadsDir); err == nil && !seen[mayorRigDir] {
			dirs = append(dirs, mayorRigDir)
			seen[mayorRigDir] = true
		}
	}
	return dirs, nil
}

// countActivePolecats counts all running polecat tmux sessions across all rigs.
// Capacity admission uses polecatCapacitySnapshotForTown instead; active sessions
// are shown for operator context only.
func countActivePolecats() int {
	listCmd := tmux.BuildCommand("list-sessions", "-F", "#{session_name}")
	out, err := listCmd.Output()
	if err != nil {
		return 0
	}

	count := 0
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if line == "" {
			continue
		}
		identity, err := session.ParseSessionName(line)
		if err != nil {
			continue
		}
		if identity.Role == session.RolePolecat {
			count++
		}
	}
	return count
}
