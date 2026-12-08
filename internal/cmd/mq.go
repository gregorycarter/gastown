package cmd

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
	"github.com/steveyegge/gastown/internal/config"
	"github.com/steveyegge/gastown/internal/git"
	"github.com/steveyegge/gastown/internal/refinery"
	"github.com/steveyegge/gastown/internal/rig"
	"github.com/steveyegge/gastown/internal/style"
	"github.com/steveyegge/gastown/internal/workspace"
)

// MQ command flags
var (
	// Submit flags
	mqSubmitBranch    string
	mqSubmitIssue     string
	mqSubmitEpic      string
	mqSubmitPriority  int
	mqSubmitNoCleanup bool
	mqSubmitSkipDeps  bool
	mqSubmitResubmit  bool
	mqSubmitPartial   bool

	// Retry flags
	mqRetryNow bool

	// Reject flags
	mqRejectReason string
	mqRejectNotify bool
	mqRejectStdin  bool // Read reason from stdin
	mqRejectNoResl bool // Suppress re-dispatch when the worker session is dead

	// List command flags
	mqListReady  bool
	mqListStatus string
	mqListWorker string
	mqListEpic   string
	mqListJSON   bool
	mqListVerify bool

	// Status command flags
	mqStatusJSON bool

	// Integration land flags
	mqIntegrationLandForce     bool
	mqIntegrationLandSkipTests bool
	mqIntegrationLandDryRun    bool

	// Integration status flags
	mqIntegrationStatusJSON bool

	// Integration create flags
	mqIntegrationCreateBranch     string
	mqIntegrationCreateBaseBranch string
	mqIntegrationCreateForce      bool
)

var mqCmd = &cobra.Command{
	Use:     "mq",
	Aliases: []string{"mr"},
	GroupID: GroupWork,
	Short:   "Merge queue operations",
	RunE:    requireSubcommand,
	Long: `Manage merge requests and the merge queue for a rig.

Alias: 'gt mr' is equivalent to 'gt mq' (merge request vs merge queue).

The merge queue tracks work branches from polecats waiting to be merged.
Use these commands to view, submit, retry, and manage merge requests.`,
}

var mqSubmitCmd = &cobra.Command{
	Use:   "submit",
	Short: "Submit current branch to the merge queue",
	Long: `Submit the current branch to the merge queue.

Creates a merge-request bead that will be processed by the Refinery.

Auto-detection:
  - Branch: current git branch
  - Issue: parsed from branch name (e.g., polecat/Nux/gp-xyz → gt-xyz)
  - Worker: parsed from branch name
  - Rig: detected from current directory
  - Target: automatically determined (see below)
  - Priority: inherited from source issue

Target branch auto-detection:
  1. If --epic is specified: target the integration branch for <epic> (using configured template)
  2. If source issue has a parent epic with an integration branch: target it
  3. Otherwise: target main

This ensures batch work on epics automatically flows to integration branches.

Polecat auto-cleanup:
  When run from a polecat work branch (polecat/<worker>/<issue>), this command
  automatically triggers polecat shutdown after submitting the MR. The polecat
  sends a lifecycle request to its Witness and waits for termination.

  Use --no-cleanup to disable this behavior (e.g., if you want to submit
  multiple MRs or continue working).

Partial submissions:
  --partial marks the MR as a prerequisite slice of the source issue. When it
  lands, post-merge closes the MR but keeps the source open (in_progress and
  hooked) and removes only this MR's awaiting-merge label. The final MR for the
  source (for example from gt done) closes it as usual.

Examples:
  gt mq submit                           # Auto-detect everything + auto-cleanup
  gt mq submit --issue gp-abc            # Explicit issue
  gt mq submit --epic gt-xyz             # Target integration branch explicitly
  gt mq submit --priority 0              # Override priority (P0)
  gt mq submit --no-cleanup              # Submit without auto-cleanup
  gt mq submit --issue gp-abc --no-cleanup --partial  # Prerequisite MR; source stays open`,
	RunE: runMqSubmit,
}

var mqRetryCmd = &cobra.Command{
	Use:   "retry <rig> <mr-id>",
	Short: "Retry a failed merge request",
	Long: `Retry a failed merge request.

Resets a failed MR so it can be processed again by the refinery.
The MR must be in a failed state (open with an error).

Examples:
  gt mq retry greenplace gp-mr-abc123
  gt mq retry greenplace gp-mr-abc123 --now`,
	Args: cobra.ExactArgs(2),
	RunE: runMQRetry,
}

var mqListCmd = &cobra.Command{
	Use:   "list <rig>",
	Short: "Show the merge queue",
	Long: `Show the merge queue for a rig.

Lists all pending merge requests waiting to be processed.

Output format:
  ID          STATUS       PRIORITY  BRANCH                    WORKER  AGE
  gt-mr-001   ready        P0        polecat/Nux/gp-xyz        Nux     5m
  gt-mr-002   in_progress  P1        polecat/Toast/gt-abc      Toast   12m
  gt-mr-003   blocked      P1        polecat/Capable/gt-def    Capable 8m
              (waiting on gt-mr-001)

Examples:
  gt mq list greenplace
  gt mq list greenplace --ready
  gt mq list greenplace --status=open
  gt mq list greenplace --worker=Nux`,
	Args: cobra.ExactArgs(1),
	RunE: runMQList,
}

var mqRejectCmd = &cobra.Command{
	Use:   "reject <rig> <mr-id-or-branch>",
	Short: "Reject a merge request",
	Long: `Manually reject a merge request.

This closes the MR with a 'rejected' status without merging.
The source issue is NOT closed (work is not done).

Examples:
  gt mq reject greenplace polecat/Nux/gp-xyz --reason "Does not meet requirements"
  gt mq reject greenplace mr-Nux-12345 --reason "Superseded by other work" --notify`,
	Args: cobra.ExactArgs(2),
	RunE: runMQReject,
}

// Post-merge flags
var mqPostMergeSkipBranchDelete bool
var mqPostMergePreLandingBase string
var mqPostMergeLanded string
var mqPostMergeMechanicalLanding string
var mqPostMergeMechanicalRecord string
var mqPostMergeSubmittedHead string

var mqPostMergeCmd = &cobra.Command{
	Use:   "post-merge <rig> <mr-id>",
	Short: "Run post-merge cleanup (close MR, delete branch)",
	Long: `Perform post-merge cleanup after a successful merge.

This command consolidates post-merge steps into a single atomic operation:
	 1. Verify the target branch contains the submitted source head
	 2. Close the MR bead (status: merged)
	 3. Close the source issue
	 4. Delete the remote polecat branch at the submitted head (unless --skip-branch-delete)

Designed for use by the refinery formula after a successful merge to main.
The branch name is read from the MR bead, so no manual branch argument is needed.

For a consolidated linear series, --pre-landing-base accepts the exact target
revision recorded immediately before that landing. It selects a strict proof of
the final nonempty source delta against a freshly fetched target tree. The source
base is derived from that boundary; missing changes, conflicts, ambiguous or merge
histories and custom merge semantics reject. Do not substitute an intermediate
source commit or a post-landing revision. Normal closure and dependency guards
still apply; this option neither rewrites the submitted head nor forces closure.

For one member of an atomic batch push, add --landed <sha>: the exact commit
that landed this member, with --pre-landing-base the commit immediately before
it (the batch base or the previous member's landed commit). The proof then
requires pre-landing < landed <= fetched target and that the submitted delta
on --pre-landing-base gives exactly landed's tree, instead of re-merging it onto
a tip that also holds later batch members (kasb-6fa8o).

Examples:
  gt mq post-merge gastown gt-mr-abc123
  gt mq post-merge gastown gt-mr-abc123 --skip-branch-delete`,
	Args: cobra.ExactArgs(2),
	RunE: runMQPostMerge,
}

type mqPostMergeManager interface {
	FindMRForPostMerge(idOrBranch string) (*refinery.MergeRequest, error)
	PostMergeMR(mr *refinery.MergeRequest) (*refinery.PostMergeResult, error)
}

type mqPostMergeGit interface {
	EnsureSubmittedCommit(remote, branch, commit string) error
	VerifyPushedCommitReachableFromPushTarget(remote, branch, commit string) error
	SubmittedWorkLandingReceipt(remote, branch, commit string) (string, error)
	SubmittedSeriesLandingReceipt(remote, branch, commit, preLandingBase string) (string, error)
	SubmittedSeriesLandedReceipt(remote, branch, commit, preLandingBase, landed string) (string, error)
	PushRemoteBranchTip(remote, branch string) (string, error)
	HasOpenPullRequest(ref git.PullRequestRef) bool
	Rev(ref string) (string, error)
	DeleteRemoteBranchIfAt(remote, branch, expectedHash string) error
	DeleteBranch(branch string, force bool) error
}

type mqPostMergeBranchCleanup struct {
	Branch   string
	NoBranch bool
	Skipped  bool
	// NoRecordedHead: the MR was proved on an adopted lander head (hq-nd0bpp);
	// there is no submitter-recorded head to lease the delete on, so it is kept.
	NoRecordedHead bool
	Partial        bool // partial MR: the worker continues on this branch
	Disabled       bool
	OpenPR         bool
	AlreadyGone    bool
	RemoteDeleted  bool
	LocalDeleted   bool
}

var mqStatusCmd = &cobra.Command{
	Use:   "status <id>",
	Short: "Show detailed merge request status",
	Long: `Display detailed information about a merge request.

Shows all MR fields, current status with timestamps, dependencies,
blockers, and processing history.

Example:
  gt mq status gp-mr-abc123`,
	Args: cobra.ExactArgs(1),
	RunE: runMqStatus,
}

var mqIntegrationCmd = &cobra.Command{
	Use:   "integration",
	Short: "Manage integration branches for epics",
	RunE:  requireSubcommand,
	Long: `Manage integration branches for batch work on epics.

Integration branches allow multiple MRs for an epic to target a shared
branch instead of main. After all epic work is complete, the integration
branch is landed to main as a single atomic unit.

Commands:
  create  Create an integration branch for an epic
  land    Merge integration branch to main
  status  Show integration branch status`,
}

var mqIntegrationCreateCmd = &cobra.Command{
	Use:   "create <epic-id>",
	Short: "Create an integration branch for an epic",
	Long: `Create an integration branch for batch work on an epic.

Creates a branch from main and pushes it to origin. Future MRs for this
epic's children can target this branch.

Branch naming:
  Default: integration/<sanitized-title> (e.g., integration/add-user-auth)
  Config:  Set merge_queue.integration_branch_template in rig settings
  Override: Use --branch flag for one-off customization

Template variables:
  {title}  - Sanitized epic title (e.g., "add-user-authentication")
  {epic}   - Full epic ID (e.g., "RA-123")
  {prefix} - Epic prefix before first hyphen (e.g., "RA")
  {user}   - Git user.name (e.g., "klauern")

If two epics produce the same branch name, a numeric suffix from the
epic ID is appended automatically (e.g., integration/add-auth-123).

Actions:
  1. Verify epic exists
  2. Create branch from main (using template or --branch)
  3. Push to origin
  4. Store actual branch name in epic metadata

Examples:
  gt mq integration create gt-auth-epic
  # Creates integration/add-user-authentication (from epic title)

  gt mq integration create RA-123 --branch "klauern/PROJ-1234/{epic}"
  # Creates klauern/PROJ-1234/RA-123`,
	Args: cobra.ExactArgs(1),
	RunE: runMqIntegrationCreate,
}

var mqIntegrationLandCmd = &cobra.Command{
	Use:   "land <epic-id>",
	Short: "Merge integration branch to main",
	Long: `Merge an epic's integration branch to main.

Lands all work for an epic by merging its integration branch to main
as a single atomic merge commit.

Actions:
  1. Verify all MRs targeting integration/<epic> are merged
  2. Verify integration branch exists
  3. Merge integration/<epic> to main (--no-ff)
  4. Run tests on main
  5. Push to origin
  6. Delete integration branch
  7. Update epic status

Options:
  --force       Land even if some MRs still open
  --skip-tests  Skip test run
  --dry-run     Preview only, make no changes

Examples:
  gt mq integration land gt-auth-epic
  gt mq integration land gt-auth-epic --dry-run
  gt mq integration land gt-auth-epic --force --skip-tests`,
	Args: cobra.ExactArgs(1),
	RunE: runMqIntegrationLand,
}

var mqIntegrationStatusCmd = &cobra.Command{
	Use:   "status <epic-id>",
	Short: "Show integration branch status for an epic",
	Long: `Display the status of an integration branch.

Shows:
  - Integration branch name and creation date
  - Number of commits ahead of main
  - Merged MRs (closed, targeting integration branch)
  - Pending MRs (open, targeting integration branch)

Example:
  gt mq integration status gt-auth-epic`,
	Args: cobra.ExactArgs(1),
	RunE: runMqIntegrationStatus,
}

func init() {
	// Submit flags
	mqSubmitCmd.Flags().StringVar(&mqSubmitBranch, "branch", "", "Source branch (default: current branch)")
	mqSubmitCmd.Flags().StringVar(&mqSubmitIssue, "issue", "", "Source issue ID (default: parse from branch name)")
	mqSubmitCmd.Flags().StringVar(&mqSubmitEpic, "epic", "", "Target epic's integration branch instead of main")
	mqSubmitCmd.Flags().IntVarP(&mqSubmitPriority, "priority", "p", -1, "Override priority (0-4, default: inherit from issue)")
	mqSubmitCmd.Flags().BoolVar(&mqSubmitNoCleanup, "no-cleanup", false, "Don't auto-cleanup after submit (for polecats)")
	mqSubmitCmd.Flags().BoolVar(&mqSubmitSkipDeps, "skip-deps", false, "Skip molecule step dependency check")
	mqSubmitCmd.Flags().BoolVar(&mqSubmitResubmit, "resubmit", false, "Resubmit after a fix (skips dependency check)")
	mqSubmitCmd.Flags().BoolVar(&mqSubmitPartial, "partial", false, "Prerequisite MR: landing it must not close the source issue (more work follows)")

	// Retry flags
	mqRetryCmd.Flags().BoolVar(&mqRetryNow, "now", false, "Immediately process instead of waiting for refinery loop")

	// List flags
	mqListCmd.Flags().BoolVar(&mqListReady, "ready", false, "Show only ready-to-merge (no blockers)")
	mqListCmd.Flags().StringVar(&mqListStatus, "status", "", "Filter by status (open, in_progress, closed)")
	mqListCmd.Flags().StringVar(&mqListWorker, "worker", "", "Filter by worker name")
	mqListCmd.Flags().StringVar(&mqListEpic, "epic", "", "Show MRs targeting integration/<epic>")
	mqListCmd.Flags().BoolVar(&mqListJSON, "json", false, "Output as JSON")
	mqListCmd.Flags().BoolVar(&mqListVerify, "verify", false, "Verify branches exist in git (shows MISSING for deleted branches)")

	// Reject flags
	mqRejectCmd.Flags().StringVarP(&mqRejectReason, "reason", "r", "", "Reason for rejection (required unless --stdin)")
	mqRejectCmd.Flags().BoolVar(&mqRejectNotify, "notify", false, "Send mail notification to worker")
	mqRejectCmd.Flags().BoolVar(&mqRejectStdin, "stdin", false, "Read reason from stdin (avoids shell quoting issues)")
	mqRejectCmd.Flags().BoolVar(&mqRejectNoResl, "no-resling", false, "Do not re-dispatch the source bead when the worker session is dead (workflow.close_on_merge only)")

	// Status flags
	mqStatusCmd.Flags().BoolVar(&mqStatusJSON, "json", false, "Output as JSON")

	// Post-merge flags
	mqPostMergeCmd.Flags().BoolVar(&mqPostMergeSkipBranchDelete, "skip-branch-delete", false, "Skip remote branch deletion")
	mqPostMergeCmd.Flags().StringVar(&mqPostMergeMechanicalLanding, "mechanical-landing", "", "Prove this landed commit as the submission plus the declared mechanical rewrite in --mechanical-record (kasb-1dxro)")
	mqPostMergeCmd.Flags().StringVar(&mqPostMergeMechanicalRecord, "mechanical-record", "", "JSON {paths, renames} written by the lander's mechanical resolver; required with --mechanical-landing")
	mqPostMergeCmd.Flags().StringVar(&mqPostMergePreLandingBase, "pre-landing-base", "", "Prove the final submitted series against this exact pre-landing target SHA (strict content proof; no guard bypass)")
	mqPostMergeCmd.Flags().StringVar(&mqPostMergeSubmittedHead, "submitted-head", "", "With --pre-landing-base and --landed or --mechanical-landing: the full source head the lander actually landed; used ONLY when the MR records no commit_sha (operator/no-head MRs, hq-nd0bpp). The strict proof then runs on it unchanged")
	mqPostMergeCmd.Flags().StringVar(&mqPostMergeLanded, "landed", "", "With --pre-landing-base: the exact commit that landed this MR (batch member); prove its tree is the submitted delta on the pre-landing SHA (kasb-6fa8o)")

	// Add subcommands
	mqCmd.AddCommand(mqSubmitCmd)
	mqCmd.AddCommand(mqRetryCmd)
	mqCmd.AddCommand(mqListCmd)
	mqCmd.AddCommand(mqRejectCmd)
	mqCmd.AddCommand(mqStatusCmd)
	mqCmd.AddCommand(mqPostMergeCmd)

	// Integration branch subcommands
	mqIntegrationCreateCmd.Flags().StringVar(&mqIntegrationCreateBranch, "branch", "", "Override branch name template (supports {title}, {epic}, {prefix}, {user})")
	mqIntegrationCreateCmd.Flags().StringVar(&mqIntegrationCreateBaseBranch, "base-branch", "", "Create integration branch from this branch instead of main")
	mqIntegrationCreateCmd.Flags().BoolVar(&mqIntegrationCreateForce, "force", false, "Recreate integration branch even if one already exists")
	mqIntegrationCmd.AddCommand(mqIntegrationCreateCmd)

	// Integration land flags
	mqIntegrationLandCmd.Flags().BoolVar(&mqIntegrationLandForce, "force", false, "Land even if some MRs still open")
	mqIntegrationLandCmd.Flags().BoolVar(&mqIntegrationLandSkipTests, "skip-tests", false, "Skip test run")
	mqIntegrationLandCmd.Flags().BoolVar(&mqIntegrationLandDryRun, "dry-run", false, "Preview only, make no changes")
	mqIntegrationCmd.AddCommand(mqIntegrationLandCmd)

	// Integration status flags
	mqIntegrationStatusCmd.Flags().BoolVar(&mqIntegrationStatusJSON, "json", false, "Output as JSON")
	mqIntegrationCmd.AddCommand(mqIntegrationStatusCmd)

	mqCmd.AddCommand(mqIntegrationCmd)

	rootCmd.AddCommand(mqCmd)
}

// findCurrentRig determines the current rig from the working directory.
// Returns the rig name and rig object, or an error if not in a rig.
func findCurrentRig(townRoot string) (string, *rig.Rig, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", nil, fmt.Errorf("getting current directory: %w", err)
	}

	// Get relative path from town root to cwd
	relPath, err := filepath.Rel(townRoot, cwd)
	if err != nil {
		return "", nil, fmt.Errorf("computing relative path: %w", err)
	}

	// The first component of the relative path should be the rig name
	parts := strings.Split(relPath, string(filepath.Separator))
	rigName := ""
	if len(parts) > 0 && parts[0] != "" && parts[0] != "." {
		rigName = parts[0]
	}

	// When gt is invoked via shell alias (cd ~/gt && gt), cwd is the town
	// root and relPath is ".". Fall back to GT_RIG env var.
	if rigName == "" {
		rigName = os.Getenv("GT_RIG")
	}
	if rigName == "" {
		return "", nil, fmt.Errorf("not inside a rig directory (and GT_RIG not set)")
	}

	// Load rig manager and get the rig
	rigsConfigPath := filepath.Join(townRoot, "mayor", "rigs.json")
	rigsConfig, err := config.LoadRigsConfig(rigsConfigPath)
	if err != nil {
		rigsConfig = &config.RigsConfig{Rigs: make(map[string]config.RigEntry)}
	}

	g := git.NewGit(townRoot)
	rigMgr := rig.NewManager(townRoot, rigsConfig, g)
	r, err := rigMgr.GetRig(rigName)
	if err != nil {
		return "", nil, fmt.Errorf("rig '%s' not found: %w", rigName, err)
	}

	return rigName, r, nil
}

func runMQRetry(cmd *cobra.Command, args []string) error {
	rigName := args[0]
	mrID := args[1]

	mgr, _, _, err := getRefineryManager(rigName)
	if err != nil {
		return err
	}

	// Get the MR first to show info
	mr, err := mgr.GetMR(mrID)
	if err != nil {
		if err == refinery.ErrMRNotFound {
			return fmt.Errorf("merge request '%s' not found in rig '%s'", mrID, rigName)
		}
		return fmt.Errorf("getting merge request: %w", err)
	}

	// Show what we're retrying
	fmt.Printf("Retrying merge request: %s\n", mrID)
	fmt.Printf("  Branch: %s\n", mr.Branch)
	fmt.Printf("  Worker: %s\n", mr.Worker)
	if mr.Error != "" {
		fmt.Printf("  Previous error: %s\n", style.Dim.Render(mr.Error))
	}

	// Perform the retry
	if err := mgr.Retry(mrID, mqRetryNow); err != nil {
		if err == refinery.ErrMRNotFailed {
			return fmt.Errorf("merge request '%s' has not failed (status: %s)", mrID, mr.Status)
		}
		return fmt.Errorf("retrying merge request: %w", err)
	}

	if mqRetryNow {
		fmt.Printf("%s Merge request processed\n", style.Bold.Render("✓"))
	} else {
		fmt.Printf("%s Merge request queued for retry\n", style.Bold.Render("✓"))
		fmt.Printf("  %s\n", style.Dim.Render("Will be processed on next refinery cycle"))
	}

	return nil
}

func runMQReject(cmd *cobra.Command, args []string) error {
	// Handle --stdin: read reason from stdin (avoids shell quoting issues)
	if mqRejectStdin {
		if mqRejectReason != "" {
			return fmt.Errorf("cannot use --stdin with --reason/-r")
		}
		data, err := io.ReadAll(os.Stdin)
		if err != nil {
			return fmt.Errorf("reading stdin: %w", err)
		}
		mqRejectReason = strings.TrimRight(string(data), "\n")
	}

	// Require reason via --reason or --stdin
	if mqRejectReason == "" {
		return fmt.Errorf("required flag \"reason\" not set (use --reason/-r or --stdin)")
	}

	rigName := args[0]
	mrIDOrBranch := args[1]

	mgr, _, _, err := getRefineryManager(rigName)
	if err != nil {
		return err
	}

	townRoot, townErr := workspace.FindFromCwd()
	if townErr != nil {
		townRoot = ""
	}
	closeOnMerge := config.CloseOnMergeEnabledForTown(townRoot)

	result, err := mgr.RejectMRWithOptions(mrIDOrBranch, mqRejectReason, refinery.RejectOptions{
		Notify:       mqRejectNotify,
		NoResling:    mqRejectNoResl,
		CloseOnMerge: closeOnMerge,
	})
	if err != nil {
		return fmt.Errorf("rejecting MR: %w", err)
	}

	fmt.Printf("%s Rejected: %s\n", style.Bold.Render("✗"), result.Branch)
	fmt.Printf("  Worker: %s\n", result.Worker)
	fmt.Printf("  Reason: %s\n", mqRejectReason)

	if result.IssueID != "" {
		if closeOnMerge {
			fmt.Printf("  Issue:  %s %s\n", result.IssueID, style.Dim.Render("(rejection recorded; reopened if it was closed)"))
		} else {
			fmt.Printf("  Issue:  %s %s\n", result.IssueID, style.Dim.Render("(not closed - work not done)"))
		}
	}

	if mqRejectNotify {
		fmt.Printf("  %s\n", style.Dim.Render("Worker notified via mail"))
	}

	return nil
}

func runMQPostMerge(_ *cobra.Command, args []string) error {
	rigName := args[0]
	mrID := args[1]

	mgr, r, _, err := getRefineryManager(rigName)
	if err != nil {
		return err
	}
	rigGit, err := getRigGit(r.Path)
	if err != nil {
		return fmt.Errorf("post-merge proof: %w", err)
	}

	result, branchCleanup, err := runVerifiedMQPostMergeWithBase(mgr, r.Path, rigGit, mrID, mqPostMergeSkipBranchDelete, mqPostMergePreLandingBase)
	if err != nil {
		return fmt.Errorf("post-merge cleanup: %w", err)
	}

	mr := result.MR
	fmt.Printf("%s Post-merge: %s\n", style.Bold.Render("✓"), mr.ID)
	fmt.Printf("  Branch: %s\n", mr.Branch)
	fmt.Printf("  Worker: %s\n", mr.Worker)

	if result.MRClosed {
		fmt.Printf("  %s MR closed (merged)\n", style.Success.Render("✓"))
	}
	if result.SourceIssueKeptOpen {
		fmt.Printf("  %s Source kept open (partial submission): %s\n", style.Success.Render("✓"), result.SourceIssueID)
	} else if result.SourceIssueClosed {
		fmt.Printf("  %s Source issue closed: %s\n", style.Success.Render("✓"), result.SourceIssueID)
	} else if result.SourceIssueNotFound {
		fmt.Printf("  %s Source issue: %s %s\n", style.Dim.Render("○"), result.SourceIssueID, style.Dim.Render("(already closed or not found)"))
	}

	if branchCleanup.NoBranch {
		fmt.Printf("  %s No branch name in MR (skipping branch delete)\n", style.Dim.Render("○"))
	} else if branchCleanup.Skipped {
		fmt.Printf("  %s Branch delete skipped (--skip-branch-delete)\n", style.Dim.Render("○"))
	} else if branchCleanup.NoRecordedHead {
		fmt.Printf("  %s Branch kept: MR records no head; proved on the lander's head (hq-nd0bpp)\n", style.Dim.Render("○"))
	} else if branchCleanup.Partial {
		fmt.Printf("  %s Branch kept for the worker (partial submission): %s\n", style.Dim.Render("○"), mr.Branch)
	} else if branchCleanup.Disabled {
		fmt.Printf("  %s Branch delete disabled by config\n", style.Dim.Render("○"))
	} else if branchCleanup.OpenPR {
		fmt.Printf("  %s Skipping remote branch delete for %s: open PR exists (gas-fk4)\n", style.Dim.Render("○"), mr.Branch)
	} else if branchCleanup.AlreadyGone {
		fmt.Printf("  %s Remote branch already absent: %s\n", style.Dim.Render("○"), mr.Branch)
	} else if branchCleanup.RemoteDeleted {
		fmt.Printf("  %s Deleted remote branch: %s\n", style.Success.Render("✓"), mr.Branch)
	}

	if branchCleanup.LocalDeleted {
		fmt.Printf("  %s Deleted local branch: %s\n", style.Success.Render("✓"), mr.Branch)
	}

	return nil
}

func runVerifiedMQPostMerge(mgr mqPostMergeManager, rigPath string, rigGit mqPostMergeGit, mrID string, skipBranchDelete bool) (*refinery.PostMergeResult, mqPostMergeBranchCleanup, error) {
	return runVerifiedMQPostMergeWithBase(mgr, rigPath, rigGit, mrID, skipBranchDelete, "")
}

func runVerifiedMQPostMergeWithBase(mgr mqPostMergeManager, rigPath string, rigGit mqPostMergeGit, mrID string, skipBranchDelete bool, preLandingBase string) (*refinery.PostMergeResult, mqPostMergeBranchCleanup, error) {
	mr, err := mgr.FindMRForPostMerge(mrID)
	if err != nil {
		return nil, mqPostMergeBranchCleanup{}, err
	}
	adoptedHead, err := adoptLanderSubmittedHead(mr, mqPostMergeSubmittedHead, preLandingBase)
	if err != nil {
		return nil, mqPostMergeBranchCleanup{}, err
	}
	if err := verifyMQPostMergeProofWithBase(rigGit, mr, preLandingBase, adoptedHead); err != nil {
		return nil, mqPostMergeBranchCleanup{}, err
	}
	// The proof passed on the adopted head. Record that on the in-memory
	// snapshot only (CommitSHA stays empty), so the terminal close requires the
	// MR bead to still record no head (hq-nd0bpp).
	mr.AdoptedHead = adoptedHead

	result, err := mgr.PostMergeMR(mr)
	if err != nil {
		return result, mqPostMergeBranchCleanup{}, err
	}

	branchCleanup, err := cleanupMQPostMergeBranch(rigPath, rigGit, result.MR, skipBranchDelete)
	return result, branchCleanup, err
}

// adoptLanderSubmittedHead returns the head the lander actually landed, for an MR
// that records no commit_sha (operator/no-head MRs, hq-nd0bpp), or "" when
// nothing is adopted. Operator and no-head MRs record no commit_sha, so
// post-merge refused them and their landed source beads stayed in_progress.
// It adopts nothing when the MR records a head; it needs --pre-landing-base so
// the strict series proof always runs; it accepts only a full lowercase 40-hex
// SHA; and it never infers a head from logs or commit messages. The MR's
// CommitSHA is never changed: the adopted head is passed to the proof as its
// own value, and the close checks that the bead still records no head.
func adoptLanderSubmittedHead(mr *refinery.MergeRequest, head, preLandingBase string) (string, error) {
	head = strings.TrimSpace(head)
	if mr == nil || head == "" || strings.TrimSpace(mr.CommitSHA) != "" {
		return "", nil
	}
	if strings.TrimSpace(preLandingBase) == "" {
		return "", fmt.Errorf("merge proof failed for MR %s: --submitted-head needs --pre-landing-base", mr.ID)
	}
	if !isFullLowerHexSHA(head) {
		return "", fmt.Errorf("merge proof failed for MR %s: --submitted-head must be a full lowercase 40-hex commit SHA, got %q", mr.ID, head)
	}
	fmt.Fprintf(os.Stderr, "post-merge: MR %s records no submitted commit_sha; proving the lander's landed head %s (hq-nd0bpp)\n", mr.ID, head)
	return head, nil
}

func isFullLowerHexSHA(s string) bool {
	return len(s) == 40 && strings.Trim(s, "0123456789abcdef") == ""
}

func verifyMQPostMergeProof(rigGit mqPostMergeGit, mr *refinery.MergeRequest) error {
	return verifyMQPostMergeProofWithBase(rigGit, mr, "", "")
}

// verifyMQPostMergeProofWithBase proves the MR's submitted head landed. The
// submitted head is mr.CommitSHA; adoptedHead (from adoptLanderSubmittedHead)
// stands in for it ONLY when the MR records none and the landing is pinned
// (--landed or --mechanical-landing), and every use of the submitted head
// below (fetch, receipts, mechanical proof, errors) uses it.
func verifyMQPostMergeProofWithBase(rigGit mqPostMergeGit, mr *refinery.MergeRequest, preLandingBase, adoptedHead string) error {
	if mr == nil {
		return fmt.Errorf("merge proof failed: merge request is missing")
	}
	target := strings.TrimSpace(mr.TargetBranch)
	if target == "" {
		return fmt.Errorf("merge proof failed for MR %s: missing target branch", mr.ID)
	}
	if source := strings.TrimSpace(mr.Branch); source != "" && source == target {
		return fmt.Errorf("merge proof failed for MR %s: source branch %s matches target branch", mr.ID, source)
	}
	commit := strings.TrimSpace(mr.CommitSHA)
	if adopted := strings.TrimSpace(adoptedHead); adopted != "" {
		// Defence in depth: the same guards as adoptLanderSubmittedHead.
		switch {
		case commit != "":
			return fmt.Errorf("merge proof failed for MR %s: adopted head %s on an MR that records commit_sha %s", mr.ID, adopted, commit)
		case strings.TrimSpace(preLandingBase) == "":
			return fmt.Errorf("merge proof failed for MR %s: --submitted-head needs --pre-landing-base", mr.ID)
		case !isFullLowerHexSHA(adopted):
			return fmt.Errorf("merge proof failed for MR %s: --submitted-head must be a full lowercase 40-hex commit SHA, got %q", mr.ID, adopted)
		case strings.TrimSpace(mqPostMergeLanded) == "" && strings.TrimSpace(mqPostMergeMechanicalLanding) == "":
			// Without a pinned landed commit the series proof also accepts a
			// delta that re-merges onto the tip as a no-op, so a reused branch
			// still holding an already-landed head would "prove" an empty
			// member and close a new MR and source (v3 review).
			return fmt.Errorf("merge proof failed for MR %s: an adopted head needs a pinned landing (--landed or --mechanical-landing)", mr.ID)
		}
		commit = adopted
	}
	if commit == "" {
		return fmt.Errorf("merge proof failed for MR %s: missing submitted commit_sha", mr.ID)
	}
	landed := strings.TrimSpace(mqPostMergeLanded)
	if landed != "" && (preLandingBase == "" || mqPostMergeMechanicalLanding != "") {
		return fmt.Errorf("merge proof failed for MR %s: --landed needs --pre-landing-base and cannot be combined with --mechanical-landing", mr.ID)
	}
	// An isolated operator checkout may have pushed the source into a different
	// object store. Obtain that pinned object before native proof, without
	// changing MR identity or replaying any product verification.
	if err := rigGit.EnsureSubmittedCommit("origin", mr.Branch, commit); err != nil {
		return fmt.Errorf("merge proof failed for MR %s: original submitted work unavailable: %w", mr.ID, err)
	}
	// Exact submitted-SHA ancestry is the fast path. After the Refinery's
	// sequential rebase the landed commit IDs differ, so the proof also accepts a
	// complete patch-equivalent series on the fetched target (bt-9or5). Anything
	// less fails closed.
	var landedSHA string
	var err error
	if mqPostMergeMechanicalLanding != "" {
		// kasb-1dxro: a landing the lander rewrote mechanically (renumbered
		// migrations, regenerated pins) is proved against its declared rewrite.
		landedSHA, err = verifyMechanicalLanding(rigGit, target, commit, mqPostMergeMechanicalLanding, mqPostMergeMechanicalRecord)
	} else if preLandingBase != "" {
		// Explicit final-net proof is an alternative to historical ancestry/cherry
		// evidence, never a fallback that ignores a failed content check.
		if landed != "" {
			landedSHA, err = rigGit.SubmittedSeriesLandedReceipt("origin", target, commit, preLandingBase, landed)
		} else {
			landedSHA, err = rigGit.SubmittedSeriesLandingReceipt("origin", target, commit, preLandingBase)
		}
	} else {
		landedSHA, err = rigGit.SubmittedWorkLandingReceipt("origin", target, commit)
	}
	if err != nil {
		return fmt.Errorf("merge proof failed for MR %s: target %s does not contain submitted head %s with a durable landing receipt: %w", mr.ID, target, commit, err)
	}
	if strings.TrimSpace(landedSHA) == "" {
		return fmt.Errorf("merge proof failed for MR %s: empty landing receipt for target %s and submitted head %s", mr.ID, target, commit)
	}
	// Persist the actual proof on the MR and source before ephemeral MR cleanup.
	// Submitted IDs can change during rebase; commit messages may omit bead IDs.
	mr.MergeCommit = strings.TrimSpace(landedSHA)
	return nil
}

func cleanupMQPostMergeBranch(rigPath string, rigGit mqPostMergeGit, mr *refinery.MergeRequest, skipBranchDelete bool) (mqPostMergeBranchCleanup, error) {
	cleanup := mqPostMergeBranchCleanup{}
	if mr == nil {
		return cleanup, fmt.Errorf("remote branch delete: merge request is missing")
	}

	cleanup.Branch = strings.TrimSpace(mr.Branch)
	if cleanup.Branch == "" {
		cleanup.NoBranch = true
		return cleanup, nil
	}
	if skipBranchDelete {
		cleanup.Skipped = true
		return cleanup, nil
	}
	// hq-nd0bpp: an adopted head is only what the lander fetched, not a head the
	// submitter recorded, and operator branches are often kept and reused. Keep
	// the branch rather than lease a delete on it. Before adoption these MRs never
	// reached this point (post-merge refused them), so nothing that used to be
	// deleted is kept now; kasb also passes --skip-branch-delete.
	if strings.TrimSpace(mr.CommitSHA) == "" && strings.TrimSpace(mr.AdoptedHead) != "" {
		cleanup.NoRecordedHead = true
		return cleanup, nil
	}
	// A partial MR's worker keeps working on this branch. Deleting it would
	// also leave a stale tracking ref that fails the worker's next
	// --force-with-lease push.
	if mr.Partial {
		cleanup.Partial = true
		return cleanup, nil
	}
	if !mqDeleteMergedBranchesEnabled(rigPath) {
		cleanup.Disabled = true
		return cleanup, nil
	}

	expectedHead := strings.TrimSpace(mr.CommitSHA)
	if expectedHead == "" {
		return cleanup, fmt.Errorf("remote branch delete %s: missing submitted commit_sha", cleanup.Branch)
	}

	// Deleting a branch with an open PR causes GitHub to auto-close the PR as
	// "closed" (not "merged"), destroying the PR audit trail. (gas-fk4)
	if rigGit.HasOpenPullRequest(git.PullRequestRef{URL: mr.PRURL, Number: mr.PRNumber, Branch: cleanup.Branch, HeadSHA: expectedHead}) {
		cleanup.OpenPR = true
	} else {
		remoteTip, err := rigGit.PushRemoteBranchTip("origin", cleanup.Branch)
		if err != nil {
			return cleanup, fmt.Errorf("remote branch delete %s: read remote branch tip: %w", cleanup.Branch, err)
		}
		if strings.TrimSpace(remoteTip) == "" {
			cleanup.AlreadyGone = true
		} else if err := rigGit.DeleteRemoteBranchIfAt("origin", cleanup.Branch, expectedHead); err != nil {
			return cleanup, fmt.Errorf("remote branch delete %s at %s: %w", cleanup.Branch, expectedHead, err)
		} else {
			cleanup.RemoteDeleted = true
		}
	}

	if deleteMQPostMergeLocalBranchIfAt(rigGit, cleanup.Branch, expectedHead) {
		cleanup.LocalDeleted = true
	}
	return cleanup, nil
}

func deleteMQPostMergeLocalBranchIfAt(rigGit mqPostMergeGit, branch, expectedHead string) bool {
	localHead, err := rigGit.Rev("refs/heads/" + branch + "^{commit}")
	if err != nil || strings.TrimSpace(localHead) != strings.TrimSpace(expectedHead) {
		return false
	}
	return rigGit.DeleteBranch(branch, false) == nil
}

func mqDeleteMergedBranchesEnabled(rigPath string) bool {
	settingsPath := filepath.Join(rigPath, "settings", "config.json")
	settings, err := config.LoadRigSettings(settingsPath)
	if err != nil || settings.MergeQueue == nil {
		return true
	}
	return settings.MergeQueue.IsDeleteMergedBranchesEnabled()
}

type mqMechanicalLandingGit interface {
	MechanicalLandingReceipt(remote, branch, submitted, landed string, rw git.MechanicalRewrite) (string, error)
}

func verifyMechanicalLanding(rigGit mqPostMergeGit, target, submitted, landed, recordPath string) (string, error) {
	mg, ok := rigGit.(mqMechanicalLandingGit)
	if !ok {
		return "", fmt.Errorf("mechanical landing proof unsupported by this git backend")
	}
	if strings.TrimSpace(recordPath) == "" {
		return "", fmt.Errorf("--mechanical-landing requires --mechanical-record")
	}
	raw, err := os.ReadFile(recordPath)
	if err != nil {
		return "", fmt.Errorf("mechanical record unavailable: %w", err)
	}
	var rw git.MechanicalRewrite
	if err := json.Unmarshal(raw, &rw); err != nil {
		return "", fmt.Errorf("mechanical record invalid: %w", err)
	}
	return mg.MechanicalLandingReceipt("origin", target, submitted, strings.TrimSpace(landed), rw)
}
