package refinery

import (
	"fmt"
	"io"
	"strings"

	"github.com/steveyegge/gastown/internal/beads"
)

type mergedWorkBeadCloseRequest struct {
	MRID        string
	Branch      string
	Target      string
	SourceIssue string
	AgentBead   string
	MergeCommit string
	// Partial: the MR is a prerequisite slice (gt mq submit --partial); more
	// work on the source follows, so the source must stay open.
	Partial bool
}

type mergedWorkBeadCloseResult struct {
	WorkBeadID string
	Closed     bool
	NotFound   bool
	KeptOpen   bool // partial MR: source left open, only its awaiting-merge:<mr> dropped
}

type workBeadCloser interface {
	Show(id string) (*beads.Issue, error)
	ForceCloseWithReason(reason string, ids ...string) error
}

// workBeadLabelUpdater is the optional label-editing half of workBeadCloser.
// It is a separate interface so existing fakes keep compiling: a closer that
// cannot update labels simply skips the awaiting-merge cleanup.
type workBeadLabelUpdater interface {
	Update(id string, opts beads.UpdateOptions) error
}

type issueReader interface {
	Show(id string) (*beads.Issue, error)
}

func closeMergedWorkBead(work workBeadCloser, agent issueReader, out io.Writer, req mergedWorkBeadCloseRequest) mergedWorkBeadCloseResult {
	logf := func(format string, args ...interface{}) {
		if out != nil {
			_, _ = fmt.Fprintf(out, format, args...)
		}
	}

	workBeadID := resolveMergedWorkBead(agent, req)
	result := mergedWorkBeadCloseResult{WorkBeadID: workBeadID}
	if workBeadID == "" {
		logf("[Refinery] Note: merged MR %s has no resolvable work bead to close\n", req.MRID)
		result.NotFound = true
		return result
	}
	if work == nil {
		logf("[Refinery] Warning: no beads client available to close work bead %s\n", workBeadID)
		result.NotFound = true
		return result
	}

	issue, err := work.Show(workBeadID)
	if err != nil || issue == nil {
		logf("[Refinery] Warning: failed to fetch work bead %s: %v\n", workBeadID, err)
		result.NotFound = true
		return result
	}
	if reason := beads.ConcreteWorkIssueRejectReason(issue); reason != "" {
		logf("[Refinery] Warning: refusing to close non-concrete work bead %s (%s)\n", workBeadID, reason)
		result.NotFound = true
		return result
	}
	if beads.IssueStatus(strings.TrimSpace(issue.Status)).IsTerminal() {
		logf("[Refinery] Work bead already closed: %s\n", workBeadID)
		result.Closed = true
		return result
	}
	if req.Partial {
		// A partial submission landed one prerequisite slice of the source
		// (kasb-6awkx: gtu9d9 and nt25k3 closed it and stranded the rest).
		// Leave status, assignee and hook alone; release only this MR's hold.
		if updater, ok := work.(workBeadLabelUpdater); ok && req.MRID != "" {
			own := beads.AwaitingMergeLabel(req.MRID)
			for _, label := range beads.AwaitingMergeLabels(issue) {
				if label != own {
					continue
				}
				if err := updater.Update(workBeadID, beads.UpdateOptions{RemoveLabels: []string{own}}); err != nil {
					logf("[Refinery] Warning: could not clear %s on %s: %v\n", own, workBeadID, err)
				}
				break
			}
		}
		logf("[Refinery] Source kept open (partial submission): %s\n", workBeadID)
		result.KeptOpen = true
		return result
	}
	if reason := refineryMergedWorkBeadCloseBlockReason(issue); reason != "" {
		logf("[Refinery] Warning: refusing to close non-mergeable work bead %s (%s)\n", workBeadID, reason)
		result.NotFound = true
		return result
	}

	// Drop the awaiting-merge hold before closing. gt done parks a submitted
	// source bead as in_progress + awaiting-merge:<mr> (workflow.close_on_merge);
	// this is the receipt that releases it, so a closed bead never keeps a
	// pending-merge marker that gt doctor and the convoy feeder would still read.
	if updater, ok := work.(workBeadLabelUpdater); ok {
		if held := beads.AwaitingMergeLabels(issue); len(held) > 0 {
			if err := updater.Update(workBeadID, beads.UpdateOptions{RemoveLabels: held}); err != nil {
				logf("[Refinery] Warning: could not clear %v on %s: %v\n", held, workBeadID, err)
			}
		}
	}

	// The first line must keep the "Merged in " prefix: convoy merge-blocks
	// resolution (internal/convoy/operations.go, beads.go:491) treats it as the
	// proof that a blocker actually landed. The landed SHA goes on the next
	// line so the close reason answers "merged what, via which MR".
	closeReason := fmt.Sprintf("Merged in %s", req.MRID)
	if req.MergeCommit != "" {
		closeReason = fmt.Sprintf("%s\nmerged %s via %s", closeReason, req.MergeCommit, req.MRID)
		closeReason = fmt.Sprintf("%s\ntarget_branch: %s\ncommit_sha: %s", closeReason, req.Target, req.MergeCommit)
	}

	if err := work.ForceCloseWithReason(closeReason, workBeadID); err != nil {
		if issue, showErr := work.Show(workBeadID); showErr == nil && issue != nil &&
			beads.ConcreteWorkIssueRejectReason(issue) == "" &&
			beads.IssueStatus(strings.TrimSpace(issue.Status)).IsTerminal() {
			logf("[Refinery] Work bead already closed: %s\n", workBeadID)
			result.Closed = true
			return result
		}
		logf("[Refinery] Warning: failed to close work bead %s: %v\n", workBeadID, err)
		result.NotFound = true
		return result
	}

	logf("[Refinery] Closed work bead: %s\n", workBeadID)
	result.Closed = true
	return result
}

func resolveMergedWorkBead(agent issueReader, req mergedWorkBeadCloseRequest) string {
	if sourceIssue := cleanWorkBeadID(req.SourceIssue); sourceIssue != "" {
		return sourceIssue
	}
	if agent == nil || cleanWorkBeadID(req.AgentBead) == "" || cleanWorkBeadID(req.MRID) == "" {
		return ""
	}

	agentIssue, err := agent.Show(req.AgentBead)
	if err != nil || !beads.IsAgentBead(agentIssue) {
		return ""
	}
	fields := beads.ParseAgentFields(agentIssue.Description)
	if fields == nil {
		return ""
	}
	if fields.ActiveMR != req.MRID && fields.MRID != req.MRID {
		return ""
	}
	agentBranch := strings.TrimSpace(fields.Branch)
	requestBranch := strings.TrimSpace(req.Branch)
	if agentBranch == "" || strings.EqualFold(agentBranch, "null") {
		return ""
	}
	if requestBranch == "" || strings.EqualFold(requestBranch, "null") || agentBranch != requestBranch {
		return ""
	}
	return cleanWorkBeadID(fields.LastSourceIssue)
}

func cleanWorkBeadID(id string) string {
	id = strings.TrimSpace(id)
	if strings.EqualFold(id, "null") {
		return ""
	}
	return id
}

func refineryMergedWorkBeadCloseBlockReason(issue *beads.Issue) string {
	if fields := beads.ParseAttachmentFields(issue); fields != nil {
		switch {
		case fields.NoMerge:
			return "no_merge"
		case fields.ReviewOnly:
			return "review_only"
		case strings.EqualFold(strings.TrimSpace(fields.MergeStrategy), "local"):
			return "merge_strategy:local"
		}
	}
	return ""
}
