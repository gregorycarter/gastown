// Package beads provides merge request and gate utilities.
package beads

import (
	"encoding/json"
	"fmt"
	"strings"
)

// FindMRForBranch searches for an open merge-request bead for the given branch.
// Returns the MR bead if found, nil if not found.
// This enables idempotent `gt done` - if an MR already exists, we skip creation.
func (b *Beads) FindMRForBranch(branch string) (*Issue, error) {
	return b.findMRForBranch(branch, true)
}

// FindMRForBranchAny searches for a merge-request bead for the given branch
// across all statuses (open and closed). Used by recovery checks to determine
// if work was ever submitted to the merge queue. See #1035.
func (b *Beads) FindMRForBranchAny(branch string) (*Issue, error) {
	return b.findMRForBranch(branch, false)
}

// FindMRForBranchAndSHA searches for an open merge-request bead matching both
// the branch name AND the commit SHA. This is the correct dedup key: two MRs
// from the same branch but with different commit SHAs are distinct submissions
// (e.g., polecat fixed a gate failure and re-pushed). See GH#3032.
//
// Returns nil if no MR matches both branch and SHA. Callers should create a
// new MR in that case and supersede old MRs for the same source issue.
func (b *Beads) FindMRForBranchAndSHA(branch, commitSHA string) (*Issue, error) {
	issues, err := b.ListMergeRequests(ListOptions{
		Status: "all",
		Label:  "gt:merge-request",
	})
	if err != nil {
		return nil, err
	}

	branchPrefix := "branch: " + branch + "\n"
	for _, issue := range issues {
		if issue.Status == "closed" {
			continue
		}
		if !strings.HasPrefix(issue.Description, branchPrefix) {
			continue
		}
		// Branch matches — check commit SHA.
		// If the MR has no commit_sha field (legacy), fall back to branch-only
		// match for backward compatibility.
		fields := ParseMRFields(issue)
		if fields != nil && fields.CommitSHA != "" && commitSHA != "" {
			if fields.CommitSHA != commitSHA {
				// Same branch but different SHA — this is a stale MR.
				// Don't return it; caller will create a new MR and supersede.
				continue
			}
		}
		return issue, nil
	}

	return nil, nil
}

// findMRForBranch searches the wisps table (Dolt) for a merge-request
// bead matching the given branch.
// Uses status=all which includes all issue statuses with full descriptions.
// Ephemeral=true routes to the wisps table where MR beads live (GH#2446).
// When skipClosed is true, closed beads are excluded (for open-MR checks).
func (b *Beads) findMRForBranch(branch string, skipClosed bool) (*Issue, error) {
	branchPrefix := "branch: " + branch + "\n"

	issues, err := b.ListMergeRequests(ListOptions{
		Status: "all",
		Label:  "gt:merge-request",
	})
	if err != nil {
		return nil, err
	}
	for _, issue := range issues {
		if skipClosed && issue.Status == "closed" {
			continue
		}
		if strings.HasPrefix(issue.Description, branchPrefix) {
			return issue, nil
		}
	}

	return nil, nil
}

// FindOpenMRsForIssue returns all open merge-request beads whose source_issue
// matches the given issue ID. Used to find prior attempts when re-dispatching
// an issue and to supersede old MRs when a new one is created.
func (b *Beads) FindOpenMRsForIssue(issueID string) ([]*Issue, error) {
	issues, err := b.ListMergeRequests(ListOptions{
		Status: "open",
		Label:  "gt:merge-request",
	})
	if err != nil {
		return nil, err
	}

	var matches []*Issue
	for _, issue := range issues {
		if MatchesMRSourceIssue(issue.Description, issueID) {
			matches = append(matches, issue)
		}
	}
	return matches, nil
}

// FindPendingMRsForIssue returns every non-terminal merge-request bead
// (blocked, in_progress or open) whose source_issue matches issueID. Open MRs
// come last, so callers that take the last element prefer the newest open MR
// and otherwise the newest held one.
//
// kasb-juddf: a blocked MR (needs-repair, needs-rebase or an MR hold) still
// owns its source bead. Counting only status=open let gt done close sources
// whose change was not on main.
//
// hq-bjkbe4: the statuses are read by separate queries, so an MR that changes
// status between them (the lander moves a new MR open -> blocked within
// seconds) can be in none of the results. An empty result is therefore
// re-read once before it is trusted: the second pass sees the MR in its new
// status unless it changes status again inside the same window.
func (b *Beads) FindPendingMRsForIssue(issueID string) ([]*Issue, error) {
	matches, err := b.findPendingMRsForIssueOnce(issueID)
	if err != nil || len(matches) > 0 {
		return matches, err
	}
	return b.findPendingMRsForIssueOnce(issueID)
}

func (b *Beads) findPendingMRsForIssueOnce(issueID string) ([]*Issue, error) {
	var matches []*Issue
	seen := map[string]bool{}
	for _, status := range []string{"blocked", "in_progress", "open"} {
		issues, err := b.ListMergeRequests(ListOptions{
			Status: status,
			Label:  "gt:merge-request",
		})
		if err != nil {
			return nil, err
		}
		for _, issue := range issues {
			if !seen[issue.ID] && MatchesMRSourceIssue(issue.Description, issueID) {
				seen[issue.ID] = true
				matches = append(matches, issue)
			}
		}
	}
	return matches, nil
}

// MatchesMRSourceIssue returns true if the MR description contains a
// source_issue field matching the given issue ID exactly. The trailing
// newline in the needle prevents partial ID matches (e.g., "gt-abc"
// must not match "gt-abcdef").
func MatchesMRSourceIssue(description, issueID string) bool {
	needle := "source_issue: " + issueID + "\n"
	return strings.Contains(description, needle)
}

// pendingMRSourceQuery selects every non-terminal merge-request bead (open,
// in_progress or blocked, in the wisps table or the issues table) with its
// description, from which the source_issue is read.
const pendingMRSourceQuery = "SELECT w.id AS id, w.description AS description FROM wisps w " +
	"JOIN wisp_labels l ON w.id = l.issue_id " +
	"WHERE l.label = 'gt:merge-request' AND w.status IN ('open','in_progress','blocked') " +
	"UNION ALL " +
	"SELECT i.id AS id, i.description AS description FROM issues i " +
	"JOIN labels l ON i.id = l.issue_id " +
	"WHERE l.label = 'gt:merge-request' AND i.status IN ('open','in_progress','blocked')"

// PendingMRSourceIssues maps each source_issue named by a non-terminal
// merge-request bead in this database to that MR's ID (hq-gc6ys4).
//
// The scheduler reads this straight from the queue so a source whose MR was
// created by hand, or whose awaiting-merge hold failed, is still never fed
// to a fresh polecat while its MR is pending. One SQL query per database;
// no per-MR bd show.
func (b *Beads) PendingMRSourceIssues() (map[string]string, error) {
	out, err := b.run("sql", "--json", pendingMRSourceQuery)
	if err != nil {
		return nil, err
	}
	return parsePendingMRSources(out)
}

// parsePendingMRSources turns pendingMRSourceQuery's JSON rows into
// source_issue -> MR ID. When two pending MRs name one source, the larger ID
// wins so the answer is deterministic.
func parsePendingMRSources(out []byte) (map[string]string, error) {
	sources := map[string]string{}
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" || trimmed == "null" {
		return sources, nil
	}
	if !isJSONBytes(out) {
		return nil, fmt.Errorf("pending merge-request query: non-JSON output")
	}
	var rows []struct {
		ID          string `json:"id"`
		Description string `json:"description"`
	}
	if err := json.Unmarshal(out, &rows); err != nil {
		return nil, fmt.Errorf("pending merge-request query: %w", err)
	}
	for _, row := range rows {
		fields := ParseMRFields(&Issue{Description: row.Description})
		if fields == nil {
			continue
		}
		src := strings.TrimSpace(fields.SourceIssue)
		if src == "" || row.ID == "" {
			continue
		}
		if prev, ok := sources[src]; !ok || row.ID > prev {
			sources[src] = row.ID
		}
	}
	return sources, nil
}
