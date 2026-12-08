package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/git"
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

// listActiveMRAssessor reads MRs for `gt polecat list` and the capacity
// snapshot; tests replace it.
type listActiveMRAssessor struct {
	lookup func(ids []string) activeMRLookup
	// prepare, when set, is called once with the polecats whose active_mr
	// needs a full assessment (terminal or confirmed missing), before assess.
	prepare func(candidates map[string]*beads.AgentFields, lookup activeMRLookup)
	assess  func(polecatName string, fields *beads.AgentFields, gitSafe bool) polecat.ActiveMRAssessment
	gitSafe func(clonePath string) bool
}

// assessListActiveMRs classifies the rig's active_mr pointers for the list
// and capacity paths (hq-0fjoiu). One batched lookup reads every MR; only MRs
// it found terminal or confirmed missing get AssessActiveMR (source bead,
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
	candidates := map[string]*beads.AgentFields{}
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
		candidates[name] = f
	}
	if len(candidates) == 0 {
		return out
	}
	if a.prepare != nil {
		a.prepare(candidates, lookup)
	}
	for _, name := range polecatNames {
		f, ok := candidates[name]
		if !ok {
			continue
		}
		// Git safety only ever adds a hold. Assess as if safe first; read
		// git only when that assessment would release the hold.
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

// listActiveMRAssessDeadline bounds one pass's active_mr assessment
// (hq-rosbhc). The assessment is three batched bd reads in every pass,
// whatever the number of polecats, but one of them blocked behind a slow Dolt
// server three times on 8 Dec and `gt polecat list --json` passed its
// caller's 90 s limit. Tests shorten it.
var listActiveMRAssessDeadline = 20 * time.Second

// assessListActiveMRsBounded runs assessListActiveMRs under the per-pass
// deadline (no later than parent's own). newAssessor receives the pass
// context: build its bd client with beads.WithContext so every read it makes
// is cancelled at the deadline. When the deadline passes, the pass returns no
// verdicts and degraded=true. Each polecat then keeps the plain status
// without MR detail (status=unknown, the view before hq-0fjoiu); a released
// hold is never reported from a cut-short pass. With no timeout the verdicts
// are exactly assessListActiveMRs's.
func assessListActiveMRsBounded(parent context.Context, newAssessor func(ctx context.Context) listActiveMRAssessor, rigPath, rigName string, polecatNames []string, fieldsByName map[string]*beads.AgentFields) (map[string]listActiveMRVerdict, bool) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, listActiveMRAssessDeadline)
	defer cancel()
	done := make(chan map[string]listActiveMRVerdict, 1)
	go func() {
		done <- assessListActiveMRs(newAssessor(ctx), rigPath, rigName, polecatNames, fieldsByName)
	}()
	select {
	case verdicts := <-done:
		// A read cancelled at the deadline looks like a lookup error, which
		// would show as a blocker: fall back instead.
		if ctx.Err() == nil {
			return verdicts, false
		}
	case <-ctx.Done():
	}
	return map[string]listActiveMRVerdict{}, true
}

// batchIssueReader answers AssessActiveMR from per-rig batched reads instead
// of one bd subprocess per lookup (review of hq-0fjoiu: the per-polecat path
// held the dispatch lock for 31-145 s). IDs it never read are a lookup error,
// so the assessment stays pending (fail closed).
type batchIssueReader struct {
	issues  map[string]*beads.Issue
	missing map[string]bool
	liveMRs []*beads.Issue
	liveErr error
}

func (r *batchIssueReader) Show(id string) (*beads.Issue, error) {
	id = strings.TrimSpace(id)
	if issue, ok := r.issues[id]; ok {
		return issue, nil
	}
	if r.missing[id] {
		return nil, beads.ErrNotFound
	}
	return nil, fmt.Errorf("%s: not in the batched snapshot", id)
}

func (r *batchIssueReader) FindPendingMRsForIssue(issueID string) ([]*beads.Issue, error) {
	if r.liveErr != nil {
		return nil, r.liveErr
	}
	var out []*beads.Issue
	for _, mr := range r.liveMRs {
		if beads.MatchesMRSourceIssue(mr.Description, issueID) {
			out = append(out, mr)
		}
	}
	return out, nil
}

// querySnapshotSQLFn runs one read-only SQL query against a rig database;
// tests replace it.
var querySnapshotSQLFn = func(b *beads.Beads, query string) ([]byte, error) {
	return b.Run("sql", "--json", query)
}

type snapshotRow struct {
	ID          string  `json:"id"`
	Status      string  `json:"status"`
	Assignee    *string `json:"assignee"`
	Description *string `json:"description"`
}

func querySnapshotRows(b *beads.Beads, query string) ([]snapshotRow, error) {
	out, err := querySnapshotSQLFn(b, query)
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(string(out))
	var rows []snapshotRow
	if !strings.HasPrefix(trimmed, "[") || json.Unmarshal([]byte(trimmed), &rows) != nil {
		return nil, fmt.Errorf("unreadable sql output")
	}
	return rows, nil
}

func (row snapshotRow) issue() *beads.Issue {
	issue := &beads.Issue{ID: row.ID, Status: row.Status}
	if row.Assignee != nil {
		issue.Assignee = *row.Assignee
	}
	if row.Description != nil {
		issue.Description = *row.Description
	}
	return issue
}

// newBatchIssueReader reads, in two SQL queries, the source beads of the
// candidate polecats (id, status, assignee) and the rig's live merge
// requests (open, blocked, in_progress, with descriptions). The MR statuses
// come from the existing batched MR lookup.
func newBatchIssueReader(b *beads.Beads, candidates map[string]*beads.AgentFields, lookup activeMRLookup, onRig func(string) bool) *batchIssueReader {
	r := &batchIssueReader{issues: map[string]*beads.Issue{}, missing: map[string]bool{}}
	for id, issue := range lookup.Found {
		r.issues[id] = issue
	}
	for id := range lookup.Missing {
		r.missing[id] = true
	}
	var sources []string
	seen := map[string]bool{}
	for _, f := range candidates {
		for _, id := range []string{normalizeSnapshotID(f.LastSourceIssue), normalizeSnapshotID(f.HookBead)} {
			if id != "" && !seen[id] && sqlSafeMRID.MatchString(id) && (onRig == nil || onRig(id)) {
				seen[id] = true
				sources = append(sources, id)
			}
		}
	}
	// The two reads are independent: run them side by side.
	var wg sync.WaitGroup
	var sourceRows, liveRows []snapshotRow
	var sourceErr, liveErr error
	if len(sources) > 0 {
		quoted := make([]string, len(sources))
		for i, id := range sources {
			quoted[i] = "'" + id + "'"
		}
		in := strings.Join(quoted, ",")
		wg.Add(1)
		go func() {
			defer wg.Done()
			sourceRows, sourceErr = querySnapshotRows(b, "SELECT i.id, i.status, i.assignee FROM issues i WHERE i.id IN ("+in+") "+
				"UNION ALL SELECT w.id, w.status, w.assignee FROM wisps w WHERE w.id IN ("+in+")")
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		liveRows, liveErr = querySnapshotRows(b, "SELECT w.id, w.status, w.description FROM wisps w JOIN wisp_labels l ON w.id = l.issue_id AND l.label = 'gt:merge-request' "+
			"WHERE w.status IN ('open','blocked','in_progress') "+
			"UNION ALL SELECT i.id, i.status, i.description FROM issues i JOIN labels l ON i.id = l.issue_id AND l.label = 'gt:merge-request' "+
			"WHERE i.status IN ('open','blocked','in_progress')")
	}()
	wg.Wait()
	if len(sources) > 0 && sourceErr == nil {
		for _, row := range sourceRows {
			r.issues[row.ID] = row.issue()
		}
		for _, id := range sources {
			if _, ok := r.issues[id]; !ok {
				r.missing[id] = true
			}
		}
	}
	if liveErr != nil {
		r.liveErr = liveErr
	} else {
		for _, row := range liveRows {
			r.liveMRs = append(r.liveMRs, row.issue())
		}
	}
	return r
}

func normalizeSnapshotID(id string) string {
	id = strings.TrimSpace(id)
	if strings.EqualFold(id, "null") {
		return ""
	}
	return id
}

// newListActiveMRAssessor is the production assessor for one rig. liveGit
// selects the git check for a hold that would be released: the list path
// checks the worktree locally (clean, no stash, HEAD equal to its origin
// tracking ref; no network); capacity passes false and skips git, because
// the reuse gate re-checks git live under the polecat lock before any reuse.
func newListActiveMRAssessor(bd *beads.Beads, townRoot, rigPath, rigName string, liveGit bool) listActiveMRAssessor {
	var onRig func(string) bool
	if townRoot != "" {
		onRig = mrOnRigDB(townRoot, rigPath)
	}
	a := listActiveMRAssessor{gitSafe: func(string) bool { return true }}
	if liveGit {
		a.gitSafe = activeMRLocalGitSafe
	}
	a.lookup = func(ids []string) activeMRLookup { return lookupActiveMRs(bd, ids, onRig) }
	reader := &batchIssueReader{}
	a.prepare = func(candidates map[string]*beads.AgentFields, lookup activeMRLookup) {
		reader = newBatchIssueReader(bd, candidates, lookup, onRig)
	}
	a.assess = func(name string, f *beads.AgentFields, gitSafe bool) polecat.ActiveMRAssessment {
		return polecat.AssessActiveMR(reader, polecat.ActiveMRInput{
			ActiveMR:        f.ActiveMR,
			SourceIssueHint: agentSourceIssueHint("", f),
			RequireGitSafe:  true,
			GitSafe:         gitSafe,
			CompletionTime:  f.CompletionTime,
			Polecat:         name,
			Assignee:        rigName + "/polecats/" + name,
			Branch:          strings.TrimSpace(f.Branch),
			HookBead:        strings.TrimSpace(f.HookBead),
			Quiet:           true,
		})
	}
	return a
}

// activeMRLocalGitSafe is activeMRGitSafeForWorktree without the network:
// a clean worktree with no stash whose HEAD equals its origin tracking ref.
// A read-only view may trust the tracking ref; every acting path re-checks.
func activeMRLocalGitSafe(worktreePath string) bool {
	g := git.NewGit(worktreePath)
	branch, err := g.CurrentBranch()
	if err != nil || branch == "" || branch == "HEAD" {
		return false
	}
	// Not CheckUncommittedWork: its unpushed count runs ls-remote.
	gitStatus, err := g.Status()
	if err != nil {
		return false
	}
	stashes, err := g.StashCount()
	if err != nil || stashes > 0 {
		return false
	}
	status := &git.UncommittedWorkStatus{HasUncommittedChanges: !gitStatus.Clean, UntrackedFiles: gitStatus.Untracked, UnmergedFiles: gitStatus.Unmerged}
	status.ModifiedFiles = append(append(append([]string{}, gitStatus.Modified...), gitStatus.Added...), gitStatus.Deleted...)
	if !status.CleanExcludingRuntime() {
		return false
	}
	head, err := g.Rev("HEAD")
	if err != nil {
		return false
	}
	tracking, err := g.Rev("refs/remotes/origin/" + branch)
	return err == nil && tracking == head
}
