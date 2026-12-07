package witness

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/steveyegge/gastown/internal/workspace"
)

// Cleanup wisps (createCleanupWisp) are ephemeral, so "bd list" cannot see them
// (GH#2446); they are found with "bd query ephemeral=true". Nothing closed them:
// the MERGED-mail path exists only in formula text, and a rig that lands through
// "gt mq post-merge" never sends MERGED, so they accumulated (kasb-6hnw9: 1,051
// open in the town database, one per completion).

// CloseCleanupWispsForBranch closes every open cleanup wisp whose Branch: line is
// exactly branch. Call it only after a proven landing of that branch (post-merge).
// It searches the town database and, when different, workDir's database. Returns
// the closed wisp IDs; a partial failure returns the IDs closed so far and the
// joined errors. Best effort for callers: it never needs to fail a merge.
func CloseCleanupWispsForBranch(workDir, branch, reason string) ([]string, error) {
	return closeCleanupWispsForBranch(DefaultBdCli(), workDir, branch, reason)
}

func closeCleanupWispsForBranch(bd *BdCli, workDir, branch, reason string) ([]string, error) {
	branch = strings.TrimSpace(branch)
	if branch == "" {
		return nil, nil
	}
	if strings.TrimSpace(reason) == "" {
		reason = fmt.Sprintf("Branch %s landed", branch)
	}
	var closed []string
	var errs []error
	for _, dir := range cleanupWispDirs(workDir) {
		ids, err := openCleanupWispsForBranch(bd, dir, branch, "")
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, id := range ids {
			if err := bd.Run(dir, "close", id, "--reason", reason); err != nil {
				errs = append(errs, fmt.Errorf("closing cleanup wisp %s: %w", id, err))
				continue
			}
			closed = append(closed, id)
		}
	}
	return closed, errors.Join(errs...)
}

// OpenCleanupWispsForBranch returns the IDs of open cleanup wisps whose
// Branch: line is exactly branch, searching the same databases as
// CloseCleanupWispsForBranch. Callers use it to skip costlier checks when a
// branch has no wisp to close (hq-2qdxu3).
func OpenCleanupWispsForBranch(workDir, branch string) ([]string, error) {
	branch = strings.TrimSpace(branch)
	if branch == "" {
		return nil, nil
	}
	bd := DefaultBdCli()
	var ids []string
	var errs []error
	for _, dir := range cleanupWispDirs(workDir) {
		found, err := openCleanupWispsForBranch(bd, dir, branch, "")
		if err != nil {
			errs = append(errs, err)
			continue
		}
		ids = append(ids, found...)
	}
	return ids, errors.Join(errs...)
}

// cleanupWispDirs returns the town root first (where patrol scan creates the
// wisps), then workDir when it is a different database root.
func cleanupWispDirs(workDir string) []string {
	townRoot, err := workspace.Find(workDir)
	if err != nil || townRoot == "" {
		return []string{workDir}
	}
	if townRoot == workDir {
		return []string{townRoot}
	}
	return []string{townRoot, workDir}
}

// openCleanupWispsForBranch returns the IDs of open cleanup wisps in dir whose
// Branch: line equals branch exactly, optionally restricted to one polecat.
func openCleanupWispsForBranch(bd *BdCli, dir, branch, polecatName string) ([]string, error) {
	query := "ephemeral=true AND label=cleanup AND status=open"
	if polecatName != "" {
		query += " AND label=" + strconv.Quote("polecat:"+polecatName)
	}
	output, err := bd.Exec(dir, "query", query, "--limit", "0", "--json")
	if err != nil {
		return nil, fmt.Errorf("querying cleanup wisps: %w", err)
	}
	if output == "" || output == "[]" || output == "null" {
		return nil, nil
	}
	var items []struct {
		ID          string `json:"id"`
		Description string `json:"description"`
	}
	if err := json.Unmarshal([]byte(output), &items); err != nil {
		return nil, fmt.Errorf("parsing cleanup wisp query: %w", err)
	}
	var ids []string
	for _, item := range items {
		if item.ID != "" && cleanupWispBranch(item.Description) == branch {
			ids = append(ids, item.ID)
		}
	}
	return ids, nil
}

// cleanupWispBranch extracts the Branch: line createCleanupWisp writes.
func cleanupWispBranch(description string) string {
	for _, line := range strings.Split(description, "\n") {
		line = strings.TrimSpace(line)
		if value, ok := strings.CutPrefix(line, "Branch:"); ok {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
