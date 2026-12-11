package polecat

import (
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
)

// DefaultPhantomMRAge is how old a completion must be before an active_mr that
// resolves in NO database is treated as debris rather than pending work.
//
// Observed 2026-09-01 on bridge_town_core (bt-w25y): four polecats held
// active_mr pointers to MR wisps absent from both databases. pending_mr does
// not count toward scheduler capacity, but it blocks sandbox reuse and
// non-force nuke, so those four sandboxes sat against the 30-directory cap
// with no record that their MRs had ever closed.
const DefaultPhantomMRAge = 24 * time.Hour

// MissingActiveMRAge is how old a polecat's completion (CompletionTime) must be
// before a DEFINITIVELY missing active_mr (beads.ErrNotFound: a closed MR wisp
// that was purged) can count as stale on the moved-on paths below (hq-plvxni).
// A younger absence is the window in which the MR bead may not exist yet or
// reconcile may still repair the pointer.
const MissingActiveMRAge = time.Hour

// IssueReader is the subset of beads lookup needed to classify active_mr.
type IssueReader interface {
	Show(issueID string) (*beads.Issue, error)
}

// SourceMRLister lists a source issue's live merge requests (open, blocked or
// in_progress). *beads.Beads implements it with FindPendingMRsForIssue.
type SourceMRLister interface {
	FindPendingMRsForIssue(issueID string) ([]*beads.Issue, error)
}

// ActiveMRInput describes the active merge-request context for a polecat.
type ActiveMRInput struct {
	ActiveMR        string
	SourceIssueHint string
	RequireGitSafe  bool
	GitSafe         bool

	// TownReader is the second database to consult before declaring an MR bead
	// truly absent. MR wisps live rig-side and agent beads town-side, so a
	// lookup in one database alone cannot prove absence.
	TownReader IssueReader

	// CompletionTime is the agent bead's completion_time (RFC3339). It is the
	// durable timestamp the terminal-MR snapshot writes, and the only evidence
	// available once the MR wisp itself has been compacted away.
	CompletionTime string

	// PhantomReleaseAfter enables the absent-from-both-databases release once
	// CompletionTime is older than this. Zero disables it entirely, which is
	// how workflow.close_on_merge=false keeps upstream behaviour.
	PhantomReleaseAfter time.Duration

	// Now overrides the clock in tests.
	Now time.Time

	// Polecat, Assignee, Branch and HookBead identify the polecat whose
	// active_mr this is (hq-plvxni). With at least one of Polecat, Assignee or
	// Branch set, a missing or terminal active_mr is also stale when the work
	// has moved on although the source is still open:
	//   - the source has a live MR (open, blocked or in_progress) of ANOTHER
	//     worker: it was re-dispatched (a missing active_mr must be definitive
	//     and older than MissingActiveMRAge);
	//   - the active_mr is definitively missing and older than
	//     MissingActiveMRAge, the source is neither hooked nor assigned to this
	//     polecat, and git is safe (RequireGitSafe and GitSafe: branch pushed,
	//     worktree clean).
	// A lookup error on any of these reads keeps the MR pending.
	Polecat  string // e.g. "rust"
	Assignee string // e.g. "kasb_core/polecats/rust"
	Branch   string // this polecat's branch
	HookBead string // this polecat's hook bead, if any

	// SourceMRs lists the source's live MRs. Nil uses the reader when it
	// implements SourceMRLister.
	SourceMRs SourceMRLister

	// Quiet suppresses the "releasing" log lines: read-only views (list,
	// capacity) assess speculatively and must not report a release.
	Quiet bool
}

func (in ActiveMRInput) logf(format string, args ...any) {
	if !in.Quiet {
		log.Printf(format, args...)
	}
}

// ActiveMRAssessment is the shared active_mr classification used by recovery,
// reuse, and witness paths. Pending is fail-closed: lookup/source uncertainty
// remains blocking unless the stale MR and terminal source are both proven.
type ActiveMRAssessment struct {
	ActiveMR       string
	Pending        bool
	Reason         string
	MRStatus       string
	SourceIssue    string
	SourceTerminal bool
	Stale          bool

	// PhantomReleased records that the hold was dropped because the MR bead
	// resolves in no database and the completion is older than
	// PhantomReleaseAfter — not because the source was proven terminal.
	PhantomReleased bool

	// ReassignedTo is the live MR of another worker for the same source that
	// released this hold: the work was re-dispatched (hq-plvxni).
	ReassignedTo string

	// ReslungTo is the other polecat the source bead is now assigned to: the
	// work was re-slung, so this polecat's missing or terminal MR is not
	// pending work of its own (hq-0fjoiu).
	ReslungTo string

	// MissingReleased records that the hold was dropped because the MR is
	// definitively missing, old, the source is not this polecat's any more and
	// its branch is pushed with a clean worktree (hq-plvxni).
	MissingReleased bool
}

// AssessActiveMR returns whether active_mr still represents work pending in the
// merge queue. Missing/terminal MRs are stale only when the source issue is
// known terminal and, if requested, direct git state is safe.
func AssessActiveMR(reader IssueReader, in ActiveMRInput) ActiveMRAssessment {
	mrID := strings.TrimSpace(in.ActiveMR)
	if mrID == "" {
		return ActiveMRAssessment{}
	}
	result := ActiveMRAssessment{ActiveMR: mrID, Pending: true}
	if reader == nil {
		result.Reason = fmt.Sprintf("active_mr=%s status=unverified", mrID)
		return result
	}

	mr, err := reader.Show(mrID)
	if err != nil {
		if errors.Is(err, beads.ErrNotFound) {
			return assessStaleActiveMR(reader, in, result, "missing", nil, true)
		}
		result.Reason = fmt.Sprintf("active_mr=%s status=lookup_error: %v", mrID, err)
		return result
	}
	if mr == nil {
		return assessStaleActiveMR(reader, in, result, "missing", nil, false)
	}

	result.MRStatus = mr.Status
	if !beads.IssueStatus(mr.Status).IsTerminal() {
		result.Reason = fmt.Sprintf("active_mr=%s status=%s", mrID, mr.Status)
		return result
	}
	return assessStaleActiveMR(reader, in, result, mr.Status, mr, false)
}

// assessStaleActiveMR classifies a missing or terminal active_mr. definitive
// is true only when the MR lookup returned the typed beads.ErrNotFound.
func assessStaleActiveMR(reader IssueReader, in ActiveMRInput, result ActiveMRAssessment, mrStatus string, mr *beads.Issue, definitive bool) ActiveMRAssessment {
	result.MRStatus = mrStatus
	result.Stale = true
	sourceIssue := sourceIssueForActiveMR(in.SourceIssueHint, mr)
	result.SourceIssue = sourceIssue
	terminal, reason := terminalSourceIssue(reader, sourceIssue)
	result.SourceTerminal = terminal
	if !terminal {
		if released, age := phantomActiveMR(in, mrStatus); released {
			// gt polecat reconcile owns anything younger; this only releases
			// holds nothing can ever repair.
			result.Pending = false
			result.Reason = ""
			result.PhantomReleased = true
			in.logf("polecat: releasing phantom active_mr=%s — absent from rig and town databases, completed %s ago (>%s); source %s",
				result.ActiveMR, age.Round(time.Minute), in.PhantomReleaseAfter, sourceIssueOrUnknown(sourceIssue))
			return result
		}
		result.Reason = fmt.Sprintf("active_mr=%s status=%s %s", result.ActiveMR, mrStatus, reason)
		if in.RequireGitSafe && !in.GitSafe {
			return result // never release a hold over unsafe git state
		}
		if other, why := reassignedSourceMR(reader, in, sourceIssue, mrStatus, definitive); other != "" {
			result.Pending = false
			result.Reason = ""
			result.ReassignedTo = other
			in.logf("polecat: releasing active_mr=%s (status=%s) — source %s was re-dispatched: %s", result.ActiveMR, mrStatus, sourceIssue, why)
			return result
		} else if why != "" {
			result.Reason += " " + why
		}
		if to, why := reslungSourceOwner(reader, in, sourceIssue, mrStatus, definitive); to != "" {
			result.Pending = false
			result.Reason = ""
			result.ReslungTo = to
			in.logf("polecat: releasing active_mr=%s (status=%s) — source %s was re-slung to %s", result.ActiveMR, mrStatus, sourceIssue, to)
			return result
		} else if why != "" {
			result.Reason += " " + why
		}
		if ok, why := abandonedStaleActiveMR(reader, in, sourceIssue, mrStatus, definitive); ok {
			result.Pending = false
			result.Reason = ""
			result.MissingReleased = true
			in.logf("polecat: releasing active_mr=%s (status=%s) — %s", result.ActiveMR, mrStatus, why)
			return result
		} else if why != "" {
			result.Reason += " " + why
		}
		return result
	}
	if in.RequireGitSafe && !in.GitSafe {
		result.Reason = fmt.Sprintf("active_mr=%s status=%s source_issue=%s git_state=unsafe", result.ActiveMR, mrStatus, sourceIssue)
		return result
	}
	result.Pending = false
	result.Reason = ""
	return result
}

func sourceIssueForActiveMR(hint string, mr *beads.Issue) string {
	if mr != nil {
		if fields := beads.ParseMRFields(mr); fields != nil {
			if source := normalizeSourceIssue(fields.SourceIssue); source != "" {
				return source
			}
		}
	}
	return normalizeSourceIssue(hint)
}

func normalizeSourceIssue(source string) string {
	source = strings.TrimSpace(source)
	if strings.EqualFold(source, "null") {
		return ""
	}
	return source
}

func terminalSourceIssue(reader IssueReader, sourceIssue string) (bool, string) {
	if sourceIssue == "" {
		return false, "source_issue=<missing>"
	}
	if reader == nil {
		return false, fmt.Sprintf("source_issue=%s source_status=unverified", sourceIssue)
	}
	issue, err := reader.Show(sourceIssue)
	if err != nil {
		if errors.Is(err, beads.ErrNotFound) {
			return false, fmt.Sprintf("source_issue=%s source_status=missing", sourceIssue)
		}
		return false, fmt.Sprintf("source_issue=%s source_status=lookup_error: %v", sourceIssue, err)
	}
	if issue == nil {
		return false, fmt.Sprintf("source_issue=%s source_status=missing", sourceIssue)
	}
	if beads.IssueStatus(issue.Status).IsTerminal() {
		return true, ""
	}
	return false, fmt.Sprintf("source_issue=%s source_status=%s", sourceIssue, issue.Status)
}

// phantomActiveMR reports whether an active_mr hold is unrepairable debris: the
// MR bead resolves in neither the rig nor the town database, and the agent's
// own completion timestamp is older than PhantomReleaseAfter.
//
// Both halves are required. Absence from one database proves nothing (MR wisps
// are rig-side, agent beads town-side), and a recent absence is exactly the
// window in which gt polecat reconcile repairs the pointer from the terminal
// snapshot — releasing it early would race that repair.
func phantomActiveMR(in ActiveMRInput, mrStatus string) (bool, time.Duration) {
	if in.PhantomReleaseAfter <= 0 || mrStatus != "missing" {
		return false, 0
	}
	if in.TownReader == nil {
		return false, 0 // Cannot prove absence from both databases.
	}
	if issue, err := in.TownReader.Show(strings.TrimSpace(in.ActiveMR)); err == nil && issue != nil {
		return false, 0 // Still resolvable town-side.
	} else if err != nil && !errors.Is(err, beads.ErrNotFound) {
		return false, 0 // A lookup error is not proof of absence.
	}

	completed := strings.TrimSpace(in.CompletionTime)
	if completed == "" {
		return false, 0
	}
	at, err := time.Parse(time.RFC3339, completed)
	if err != nil {
		return false, 0
	}
	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}
	age := now.Sub(at)
	if age <= in.PhantomReleaseAfter {
		return false, 0
	}
	return true, age
}

func sourceIssueOrUnknown(sourceIssue string) string {
	if strings.TrimSpace(sourceIssue) == "" {
		return "<unknown>"
	}
	return sourceIssue
}

// identityKnown reports whether the input names the polecat at all.
func (in ActiveMRInput) identityKnown() bool {
	return strings.TrimSpace(in.Polecat) != "" || strings.TrimSpace(in.Assignee) != "" || strings.TrimSpace(in.Branch) != ""
}

// ownsWorker reports whether an MR worker or issue assignee names this
// polecat. It errs towards "mine": a false "mine" only keeps a hold.
func (in ActiveMRInput) ownsWorker(who string) bool {
	who = strings.TrimSpace(who)
	if who == "" {
		return false
	}
	if a := strings.TrimSpace(in.Assignee); a != "" && who == a {
		return true
	}
	name := strings.TrimSpace(in.Polecat)
	if name == "" {
		if a := strings.TrimSpace(in.Assignee); a != "" {
			name = a[strings.LastIndex(a, "/")+1:]
		}
	}
	return name != "" && (who == name || strings.HasSuffix(who, "/"+name))
}

// ownsBranch reports whether an MR branch is this polecat's. It errs towards
// "mine" (any polecat/<name>/ branch).
func (in ActiveMRInput) ownsBranch(branch string) bool {
	branch = strings.TrimSpace(branch)
	if branch == "" {
		return false
	}
	if b := strings.TrimSpace(in.Branch); b != "" && branch == b {
		return true
	}
	name := strings.TrimSpace(in.Polecat)
	if name == "" {
		if a := strings.TrimSpace(in.Assignee); a != "" {
			name = a[strings.LastIndex(a, "/")+1:]
		}
	}
	return name != "" && strings.HasPrefix(branch, "polecat/"+name+"/")
}

// missingOldEnough reports whether a definitively missing active_mr is older
// than MissingActiveMRAge by the agent's completion_time, and not resolvable
// in the town database either. Unknown age or a town lookup error is false.
func missingOldEnough(in ActiveMRInput) (bool, string) {
	if in.TownReader != nil {
		if issue, err := in.TownReader.Show(strings.TrimSpace(in.ActiveMR)); err == nil && issue != nil {
			return false, "mr_town=present"
		} else if err != nil && !errors.Is(err, beads.ErrNotFound) {
			return false, "mr_town=lookup_error"
		}
	}
	at, err := time.Parse(time.RFC3339, strings.TrimSpace(in.CompletionTime))
	if err != nil {
		return false, "mr_missing_age=unknown"
	}
	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}
	if age := now.Sub(at); age <= MissingActiveMRAge {
		return false, fmt.Sprintf("mr_missing_age=%s", age.Round(time.Minute))
	}
	return true, ""
}

// sourceMRLister returns the lister to use, or nil.
func sourceMRLister(reader IssueReader, in ActiveMRInput) SourceMRLister {
	if in.SourceMRs != nil {
		return in.SourceMRs
	}
	if l, ok := reader.(SourceMRLister); ok {
		return l
	}
	return nil
}

// liveSourceMRs returns the source's live MRs other than active_mr, split into
// this polecat's and other workers'. ok is false on a lookup error or an MR
// that cannot be attributed to a worker (fail closed).
func liveSourceMRs(lister SourceMRLister, in ActiveMRInput, sourceIssue string) (mine, others []string, ok bool, why string) {
	mrs, err := lister.FindPendingMRsForIssue(sourceIssue)
	if err != nil {
		return nil, nil, false, fmt.Sprintf("source_mrs=lookup_error: %v", err)
	}
	for _, mr := range mrs {
		if mr == nil {
			continue
		}
		switch beads.IssueStatus(mr.Status) {
		case beads.StatusOpen, beads.StatusBlocked, beads.StatusInProgress:
		default:
			continue
		}
		if mr.ID == strings.TrimSpace(in.ActiveMR) {
			// The listing shows active_mr itself as live: the not-found (or
			// terminal read) was wrong. Keep the hold.
			return nil, nil, false, fmt.Sprintf("active_mr=%s listed live (status=%s)", mr.ID, mr.Status)
		}
		fields := beads.ParseMRFields(mr)
		if fields == nil || normalizeSourceIssue(fields.SourceIssue) != sourceIssue {
			continue
		}
		switch {
		case in.ownsWorker(fields.Worker) || in.ownsBranch(fields.Branch):
			mine = append(mine, mr.ID)
		case strings.TrimSpace(fields.Worker) != "" || strings.TrimSpace(fields.Branch) != "":
			others = append(others, mr.ID)
		default:
			return nil, nil, false, fmt.Sprintf("source_mr=%s worker=unknown", mr.ID)
		}
	}
	return mine, others, true, ""
}

// reassignedSourceMR returns another worker's live MR for sourceIssue when the
// work was re-dispatched (hq-plvxni, thunder vs rust on kasb-6d2qm.1), or ""
// with a diagnostic. A missing active_mr must be definitive and old enough; a
// live MR of this polecat's own keeps the hold.
func reassignedSourceMR(reader IssueReader, in ActiveMRInput, sourceIssue, mrStatus string, definitive bool) (string, string) {
	if sourceIssue == "" || !in.identityKnown() {
		return "", ""
	}
	if mrStatus == "missing" {
		if !definitive {
			return "", ""
		}
		if ok, why := missingOldEnough(in); !ok {
			return "", why
		}
	}
	lister := sourceMRLister(reader, in)
	if lister == nil {
		return "", ""
	}
	mine, others, ok, why := liveSourceMRs(lister, in, sourceIssue)
	if !ok {
		return "", why
	}
	if len(mine) > 0 {
		return "", fmt.Sprintf("source_mr=%s (this polecat's)", mine[0])
	}
	if len(others) == 0 {
		return "", ""
	}
	return others[0], fmt.Sprintf("live MR %s of another worker", others[0])
}

// abandonedStaleActiveMR reports whether a definitively missing or explicitly
// terminal (closed/tombstone/merged) active_mr is debris although the source is
// still open (hq-plvxni, kasb 2026-12-11):
//   - if missing: must be definitive (beads.ErrNotFound) and older than MissingActiveMRAge;
//   - if terminal (e.g., closed as superseded/rejected): no age delay required;
//   - in both cases: source is neither hooked nor assigned to this polecat,
//     this polecat holds no live MR for the source, and git is pushed & clean.
// Any lookup error returns false (fail closed).
func abandonedStaleActiveMR(reader IssueReader, in ActiveMRInput, sourceIssue, mrStatus string, definitive bool) (bool, string) {
	if sourceIssue == "" || !in.identityKnown() {
		return false, ""
	}
	isMissing := mrStatus == "missing"
	isTerminal := !isMissing && beads.IssueStatus(mrStatus).IsTerminal()
	if !isMissing && !isTerminal {
		return false, ""
	}
	if isMissing && !definitive {
		return false, ""
	}
	if !in.RequireGitSafe || !in.GitSafe {
		return false, ""
	}
	if isMissing {
		if ok, why := missingOldEnough(in); !ok {
			return false, why
		}
	}
	if strings.TrimSpace(in.HookBead) == sourceIssue {
		return false, "source_hooked=this_polecat"
	}
	issue, err := reader.Show(sourceIssue)
	if err != nil || issue == nil {
		return false, ""
	}
	if in.ownsWorker(issue.Assignee) {
		return false, "source_assignee=this_polecat"
	}
	if issue.Status == beads.StatusHooked && strings.TrimSpace(issue.Assignee) == "" {
		return false, "source_hooked=unknown_owner"
	}
	if lister := sourceMRLister(reader, in); lister != nil {
		mine, _, ok, why := liveSourceMRs(lister, in, sourceIssue)
		if !ok {
			return false, why
		}
		if len(mine) > 0 {
			return false, fmt.Sprintf("source_mr=%s (this polecat's)", mine[0])
		}
	}
	return true, fmt.Sprintf("source %s (%s) not this polecat's, branch pushed and clean", sourceIssue, issue.Status)
}

// reslungSourceOwner returns the other polecat a source bead is assigned to
// when the work was re-slung away from this polecat (hq-0fjoiu: raider and
// thunder on 7 Dec), or "" with a diagnostic. The active_mr must already be
// missing or terminal; a missing one must be definitive (beads.ErrNotFound).
// The source must be assigned to a polecat other than this one, not hooked to
// this one, and this polecat must hold no live MR for it. Any lookup error is
// "". Callers have already applied RequireGitSafe.
func reslungSourceOwner(reader IssueReader, in ActiveMRInput, sourceIssue, mrStatus string, definitive bool) (string, string) {
	if sourceIssue == "" || !in.identityKnown() || reader == nil {
		return "", ""
	}
	if mrStatus == "missing" && !definitive {
		return "", ""
	}
	if strings.TrimSpace(in.HookBead) == sourceIssue {
		return "", ""
	}
	issue, err := reader.Show(sourceIssue)
	if err != nil || issue == nil {
		return "", ""
	}
	owner := strings.TrimSpace(issue.Assignee)
	if owner == "" || in.ownsWorker(owner) {
		return "", ""
	}
	i := strings.Index(owner, "/polecats/")
	if i <= 0 || owner[i+len("/polecats/"):] == "" || strings.Contains(owner[i+len("/polecats/"):], "/") {
		return "", "" // not a polecat: a human or crew holds it, not a re-sling
	}
	if lister := sourceMRLister(reader, in); lister != nil {
		mine, _, ok, why := liveSourceMRs(lister, in, sourceIssue)
		if !ok {
			return "", why
		}
		if len(mine) > 0 {
			return "", fmt.Sprintf("source_mr=%s (this polecat's)", mine[0])
		}
	}
	return owner, ""
}
