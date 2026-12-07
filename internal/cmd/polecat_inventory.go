package cmd

import (
	"fmt"
	"io"
	"log"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/polecat"
	"github.com/steveyegge/gastown/internal/workspace"
)

const polecatSessionKeySep = "\x00"

type polecatSessionSet map[string]string

type polecatInventoryItem struct {
	Rig            string
	Name           string
	State          polecat.State
	Issue          string
	CleanupStatus  string
	ActiveMR       string
	Branch         string
	SessionRunning bool
	SessionName    string
	Disposition    polecat.WorkstateDisposition
}

type polecatActiveWorkEvidence struct {
	BlocksCleanup        bool
	RequiresRestart      bool
	CountsTowardCapacity bool
	Blocker              string
	AssignedIssue        string
}

func newPolecatSessionSet(sessionNames []string) polecatSessionSet {
	sessions := make(polecatSessionSet, len(sessionNames))
	for _, sessionName := range sessionNames {
		rigName, polecatName, ok := parsePolecatSessionName(sessionName)
		if !ok {
			continue
		}
		sessions[polecatSessionKey(rigName, polecatName)] = sessionName
	}
	return sessions
}

func (s polecatSessionSet) lookup(rigName, polecatName string) (string, bool) {
	if s == nil {
		return "", false
	}
	sessionName, ok := s[polecatSessionKey(rigName, polecatName)]
	return sessionName, ok
}

func (s polecatSessionSet) namesForRig(rigName string) []string {
	if len(s) == 0 {
		return nil
	}
	var names []string
	for _, sessionName := range s {
		sessionRig, _, ok := parsePolecatSessionName(sessionName)
		if ok && sessionRig == rigName {
			names = append(names, sessionName)
		}
	}
	sort.Strings(names)
	return names
}

func polecatSessionKey(rigName, polecatName string) string {
	return rigName + polecatSessionKeySep + polecatName
}

func buildPolecatInventoryItem(rigName, polecatName string, fields *beads.AgentFields, activeWork *beads.Issue, sessions polecatSessionSet) polecatInventoryItem {
	return buildPolecatInventoryItemFromEvidence(rigName, polecatName, fields, assessPolecatAssignedIssueWork(activeWork), sessions)
}

func buildPolecatInventoryItemFromEvidence(rigName, polecatName string, fields *beads.AgentFields, activeWorkEvidence polecatActiveWorkEvidence, sessions polecatSessionSet) polecatInventoryItem {
	return buildPolecatInventoryItemWithMR(rigName, polecatName, fields, activeWorkEvidence, sessions, false)
}

// buildPolecatInventoryItemWithMR is buildPolecatInventoryItemFromEvidence with
// one more fact: activeMRMissing is true only when a SUCCESSFUL batched lookup
// confirmed the active_mr does not exist (a closed MR wisp, purged). The MR
// then no longer blocks; every other blocker still applies (hq-plvxni).
func buildPolecatInventoryItemWithMR(rigName, polecatName string, fields *beads.AgentFields, activeWorkEvidence polecatActiveWorkEvidence, sessions polecatSessionSet, activeMRMissing bool) polecatInventoryItem {
	return buildPolecatInventoryItemWithMRBlocker(rigName, polecatName, fields, activeWorkEvidence, sessions, activeMRMissing, "")
}

// buildPolecatInventoryItemWithMRBlocker adds the list path's active_mr
// assessment (hq-0fjoiu): activeMRReleased drops the hold exactly like a
// confirmed-missing MR, and a non-empty activeMRBlocker replaces the generic
// "status=unknown" blocker with what the lookup found.
func buildPolecatInventoryItemWithMRBlocker(rigName, polecatName string, fields *beads.AgentFields, activeWorkEvidence polecatActiveWorkEvidence, sessions polecatSessionSet, activeMRMissing bool, activeMRBlocker string) polecatInventoryItem {
	sessionName, running := sessions.lookup(rigName, polecatName)
	item := polecatInventoryItem{
		Rig:            rigName,
		Name:           polecatName,
		State:          polecat.StateIdle,
		SessionRunning: running,
		SessionName:    sessionName,
	}

	input := polecat.WorkstateInput{State: polecat.StateIdle, SessionKnown: sessions != nil, SessionRunning: running}
	if fields != nil {
		item.CleanupStatus = strings.TrimSpace(fields.CleanupStatus)
		item.ActiveMR = strings.TrimSpace(fields.ActiveMR)
		item.Branch = strings.TrimSpace(fields.Branch)
		switch beads.AgentState(strings.TrimSpace(fields.AgentState)) {
		case beads.AgentStateDone:
			item.State = polecat.StateDone
		}
		input.CleanupStatus = polecat.CleanupStatus(item.CleanupStatus)
		input.PushFailed = fields.PushFailed
		input.MRFailed = fields.MRFailed
		input.Branch = item.Branch
		input.ActiveMR = item.ActiveMR
	}

	// hq-fegsgr: agent_state=working with NO open or hooked assigned work (the
	// lookup succeeded; a lookup error arrives as blocking evidence) is stale.
	// It happens when a polecat submitted with `gt mq submit --no-cleanup` and
	// never ran gt done: the MR landed, the source closed, and agent_state
	// stayed "working" with a live idle session. Counting it as working held
	// 2 of 7 slots for 30-60 min on 1 Dec. Treat it as a completed polecat
	// whose session should have exited: done, needing recovery (cleanup was
	// never reported), and not an execution slot. Reuse still re-decides
	// from live git state under the polecat lock. "spawning" keeps counting.
	staleWorking := false
	if !activeWorkEvidence.BlocksCleanup && fields != nil {
		agentState := beads.AgentState(strings.TrimSpace(fields.AgentState))
		if agentState == beads.AgentStateWorking && staleWorkingProvable(rigName, fields.HookBead) {
			staleWorking = true
			item.State = polecat.StateDone
		} else {
			activeWorkEvidence = assessPolecatAgentStateWork(agentState)
		}
	}

	if activeWorkEvidence.BlocksCleanup {
		item.Issue = activeWorkEvidence.AssignedIssue
		if activeWorkEvidence.RequiresRestart || activeWorkEvidence.CountsTowardCapacity {
			if running {
				item.State = polecat.StateWorking
			} else {
				item.State = polecat.StateStalled
			}
		} else if running && !polecat.CleanupStatus(item.CleanupStatus).IsSafe() {
			item.State = polecat.StateReviewNeeded
		}
		input.ActiveWorkBlocker = activeWorkEvidence.Blocker
		input.ActiveWorkCountsTowardCapacity = activeWorkEvidence.CountsTowardCapacity
	} else if item.State == polecat.StateIdle && running && !polecat.CleanupStatus(item.CleanupStatus).IsSafe() {
		item.State = polecat.StateReviewNeeded
	}

	if fields != nil && !activeWorkEvidence.BlocksCleanup {
		if hookBead := strings.TrimSpace(fields.HookBead); hookBead != "" {
			input.ActiveWorkBlocker = fmt.Sprintf("hook_bead=%s status=unverified", hookBead)
		}
	}
	if item.ActiveMR != "" && !activeMRMissing {
		input.ActiveMRBlocker = "active_mr=" + item.ActiveMR + " status=unknown"
		if activeMRBlocker != "" {
			input.ActiveMRBlocker = activeMRBlocker
		}
	}

	input.State = item.State
	item.Disposition = polecat.DecideWorkstate(input)
	if staleWorking {
		// Stale is never reusable or safe to nuke on its own: a reused polecat can
		// still carry cleanup_status=clean from an earlier gt done (review).
		d := &item.Disposition
		d.Verdict = polecat.WorkstateVerdictNeedsRecovery
		if d.Reason == "" {
			d.Reason = "stale-agent-state"
		}
		d.NeedsRecovery = true
		d.Reusable = false
		d.SafeToNuke = false
		d.ReuseStatus = "idle-recovery-needed"
		d.CountsTowardCapacity = false
		d.Blockers = append(d.Blockers, "agent_state=working with no open work (stale; gt done never ran)")
	}
	return item
}

// staleWorkingProvable reports whether "no open or hooked assigned work" proves
// the polecat's work is gone: only when hook_bead names a plain bead of this
// rig that the lookup would have returned had it still been open. The lookup reads only this rig's non-ephemeral
// beads by assignee, so it proves nothing when the agent's hook is a wisp
// (formula sling), a town (hq-) bead, or another rig's bead: those keep the
// old accounting (review of hq-fegsgr).
func staleWorkingProvable(rigName, hookBead string) bool {
	hook := strings.TrimSpace(hookBead)
	if hook == "" || hook == "null" {
		// A formula sling spawns with an empty hook_bead (the wisp is created
		// after spawn) and its only work is an ephemeral wisp the lookup cannot
		// see, so an empty hook proves nothing (second review).
		return false
	}
	if strings.Contains(hook, "-wisp-") || strings.Contains(hook, "-wfs-") {
		return false
	}
	prefix := inventoryRigPrefix(rigName)
	return prefix != "" && strings.HasPrefix(hook, prefix+"-")
}

var inventoryRigPrefixCache sync.Map

// inventoryRigPrefix resolves a rig's bead prefix from the town routes, cached
// per process. "" (unknown) makes staleWorkingProvable conservative.
var inventoryRigPrefix = func(rigName string) string {
	if v, ok := inventoryRigPrefixCache.Load(rigName); ok {
		return v.(string)
	}
	prefix := ""
	if townRoot, err := workspace.FindFromCwd(); err == nil && townRoot != "" {
		prefix = strings.TrimSuffix(strings.TrimSpace(beads.GetPrefixForRig(townRoot, rigName)), "-")
	}
	inventoryRigPrefixCache.Store(rigName, prefix)
	return prefix
}

var polecatSummaryWorkStatuses = []beads.IssueStatus{
	beads.IssueStatusHooked,
	beads.StatusInProgress,
	beads.StatusOpen,
	beads.StatusBlocked,
	beads.StatusDeferred,
}

var polecatSummaryWorkStatusRank = func() map[string]int {
	ranks := make(map[string]int, len(polecatSummaryWorkStatuses))
	for i, status := range polecatSummaryWorkStatuses {
		ranks[string(status)] = i
	}
	return ranks
}()

func listActivePolecatWorkByName(bd *beads.Beads, rigName string) (map[string]*beads.Issue, error) {
	byName := make(map[string]*beads.Issue)
	issues, err := bd.ListIssueStatuses(polecatSummaryWorkStatuses...)
	if err != nil {
		return nil, err
	}
	for _, issue := range issues {
		evidence := assessPolecatAssignedIssueWork(issue)
		if !evidence.BlocksCleanup {
			continue
		}
		name, ok := polecatNameFromAssignee(rigName, issue.Assignee)
		if !ok {
			continue
		}
		if current := byName[name]; current == nil || polecatSummaryIssueRank(issue) < polecatSummaryIssueRank(current) {
			byName[name] = issue
		}
	}
	return byName, nil
}

func polecatSummaryIssueRank(issue *beads.Issue) int {
	if issue == nil {
		return len(polecatSummaryWorkStatuses)
	}
	if rank, ok := polecatSummaryWorkStatusRank[issue.Status]; ok {
		return rank
	}
	return len(polecatSummaryWorkStatuses)
}

func polecatNameFromAssignee(rigName, assignee string) (string, bool) {
	prefix := rigName + "/polecats/"
	if !strings.HasPrefix(assignee, prefix) {
		return "", false
	}
	name := strings.TrimPrefix(assignee, prefix)
	if name == "" || strings.Contains(name, "/") {
		return "", false
	}
	return name, true
}

func assessPolecatAssignedIssueWork(issue *beads.Issue) polecatActiveWorkEvidence {
	if issue == nil || beads.IsAgentBead(issue) || beads.IsProtectedBead(issue) || beads.IssueStatus(issue.Status).IsTerminal() {
		return polecatActiveWorkEvidence{}
	}
	requiresRestart := polecatSummaryIssueRequiresRestart(beads.IssueStatus(issue.Status))
	return polecatActiveWorkEvidence{
		BlocksCleanup:        true,
		RequiresRestart:      requiresRestart,
		CountsTowardCapacity: requiresRestart,
		Blocker:              fmt.Sprintf("assigned_work=%s status=%s", issue.ID, issue.Status),
		AssignedIssue:        issue.ID,
	}
}

func polecatSummaryIssueRequiresRestart(status beads.IssueStatus) bool {
	switch status {
	case beads.IssueStatusHooked, beads.StatusInProgress, beads.StatusOpen:
		return true
	default:
		return false
	}
}

func assessPolecatAgentStateWork(state beads.AgentState) polecatActiveWorkEvidence {
	if state == "" || state == beads.AgentStateIdle || state == beads.AgentStateDone || state == beads.AgentStateNuked {
		return polecatActiveWorkEvidence{}
	}
	if state.IsActive() {
		return polecatActiveWorkEvidence{
			BlocksCleanup:        true,
			RequiresRestart:      true,
			CountsTowardCapacity: true,
			Blocker:              fmt.Sprintf("agent_state=%s", state),
		}
	}
	if state.ProtectsFromCleanup() || state == beads.AgentStateEscalated {
		return polecatActiveWorkEvidence{
			BlocksCleanup: true,
			Blocker:       fmt.Sprintf("agent_state=%s", state),
		}
	}
	return polecatActiveWorkEvidence{}
}

func polecatActiveWorkLookupError(err error) polecatActiveWorkEvidence {
	if err == nil {
		return polecatActiveWorkEvidence{}
	}
	return polecatActiveWorkEvidence{
		BlocksCleanup: true,
		Blocker:       fmt.Sprintf("assigned_work status=lookup_error: %v", err),
	}
}

func parsePolecatAgentFields(issue *beads.Issue) *beads.AgentFields {
	if issue == nil {
		return nil
	}
	fields := beads.ParseAgentFields(issue.Description)
	fields.AgentState = beads.ResolveAgentState(issue.Description, issue.AgentState)
	return fields
}

// listActiveMRVerdict is the list path's view of one polecat's active_mr.
type listActiveMRVerdict struct {
	Released bool   // the hold is stale (AssessActiveMR said not pending)
	Blocker  string // otherwise, what the lookup found ("" keeps status=unknown)
}

// listActiveMRAssessor reads MRs for `gt polecat list`; tests replace it.
type listActiveMRAssessor struct {
	lookup  func(ids []string) activeMRLookup
	assess  func(polecatName string, fields *beads.AgentFields, gitSafe bool) polecat.ActiveMRAssessment
	gitSafe func(clonePath string) bool
}

// assessListActiveMRs classifies the rig's active_mr pointers for the list
// path (hq-0fjoiu). One batched lookup reads every MR; only MRs it found
// terminal or confirmed missing get the full AssessActiveMR (source bead,
// re-dispatch/re-sling, git safety), so open MRs cost no extra reads.
func assessListActiveMRs(a listActiveMRAssessor, rigPath, rigName string, polecatNames []string, fieldsByName map[string]*beads.AgentFields) map[string]listActiveMRVerdict {
	var ids []string
	seen := map[string]bool{}
	for _, name := range polecatNames {
		if f := fieldsByName[name]; f != nil {
			if mr := strings.TrimSpace(f.ActiveMR); mr != "" && !seen[mr] {
				seen[mr] = true
				ids = append(ids, mr)
			}
		}
	}
	out := map[string]listActiveMRVerdict{}
	if len(ids) == 0 {
		return out
	}
	lookup := a.lookup(ids)
	missing := confirmedMissingMRs(ids, lookup)
	for _, name := range polecatNames {
		f := fieldsByName[name]
		if f == nil {
			continue
		}
		mr := strings.TrimSpace(f.ActiveMR)
		if mr == "" {
			continue
		}
		found := lookup.Found[mr]
		if found != nil && !beads.IssueStatus(found.Status).IsTerminal() {
			out[name] = listActiveMRVerdict{Blocker: "active_mr=" + mr + " status=" + found.Status}
			continue
		}
		if found == nil && !missing[mr] {
			continue // unread: keep status=unknown
		}
		// Git safety only ever adds a hold, and proving it costs an
		// ls-remote. Assess as if safe first; read git only when that
		// assessment would release the hold.
		assessment := a.assess(name, f, true)
		if !assessment.Pending && !a.gitSafe(filepath.Join(rigPath, "polecats", name, rigName)) {
			assessment = a.assess(name, f, false)
		}
		if !assessment.Pending {
			out[name] = listActiveMRVerdict{Released: true}
		} else if assessment.Reason != "" {
			out[name] = listActiveMRVerdict{Blocker: assessment.Reason}
		}
	}
	return out
}

// newListActiveMRAssessor is the production assessor for one rig.
func newListActiveMRAssessor(bd *beads.Beads, townRoot, rigPath, rigName string) listActiveMRAssessor {
	a := listActiveMRAssessor{gitSafe: activeMRGitSafeForWorktree}
	a.lookup = func(ids []string) activeMRLookup {
		var onRig func(string) bool
		if townRoot != "" {
			onRig = mrOnRigDB(townRoot, rigPath)
		}
		return lookupActiveMRs(bd, ids, onRig)
	}
	a.assess = func(name string, f *beads.AgentFields, gitSafe bool) polecat.ActiveMRAssessment {
		// The list is read-only and may assess speculatively (gitSafe=true
		// first): AssessActiveMR's "releasing" log lines would be misleading.
		prev := log.Writer()
		log.SetOutput(io.Discard)
		defer log.SetOutput(prev)
		return polecat.AssessActiveMR(bd, polecat.ActiveMRInput{
			ActiveMR:        f.ActiveMR,
			SourceIssueHint: agentSourceIssueHint("", f),
			RequireGitSafe:  true,
			GitSafe:         gitSafe,
			CompletionTime:  f.CompletionTime,
			Polecat:         name,
			Assignee:        rigName + "/polecats/" + name,
			Branch:          strings.TrimSpace(f.Branch),
			HookBead:        strings.TrimSpace(f.HookBead),
		})
	}
	return a
}
