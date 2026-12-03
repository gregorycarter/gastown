package cmd

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/spf13/cobra"
	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/workspace"
)

// hq-2hz6kx: MR wisps live in dolt_ignore'd tables, so neither Dolt history nor
// dolt_backup can restore one. The daemon's jsonl_git_backup now exports open MR
// wisps to {archive}/{db}/open-mr-wisps*.jsonl every 15 minutes; this command
// re-creates one lost MR, under its original ID, from a given archive commit.
var (
	mqRestoreFrom        string
	mqRestoreArchive     string
	mqRestoreAllowMoved  bool
	mqRestoreDryRun      bool
	mqRestoreRecoveryRef = regexp.MustCompile(`^[0-9a-zA-Z._/~^-]+$`)
)

var mqRestoreCmd = &cobra.Command{
	Use:   "restore <mr-id> --from <archive-commit>",
	Short: "Re-create a lost open merge-request wisp from the JSONL archive",
	Long: `Re-create a merge-request wisp that was lost (for example by a banned
'bd mol wisp gc'), under its original ID, from the daemon's JSONL git archive
(default ~/.dolt-archive/git), as exported at --from.

Refuses unless every check passes:
  - the MR ID does not exist now
  - the MR row is in that commit's {db}/open-mr-wisps.jsonl
  - its source bead exists and is not closed
  - its branch exists on origin
  - the branch head on origin equals the exported commit_sha (--allow-moved
    accepts a moved head; the Refinery still verifies before landing)

Labels and dependencies are restored from the same export. Use --dry-run first.`,
	Args:         cobra.ExactArgs(1),
	RunE:         runMQRestore,
	SilenceUsage: true,
}

func init() {
	mqRestoreCmd.Flags().StringVar(&mqRestoreFrom, "from", "", "Archive git commit (or ref) holding the MR (required)")
	mqRestoreCmd.Flags().StringVar(&mqRestoreArchive, "archive", "", "JSONL archive repository (default ~/.dolt-archive/git)")
	mqRestoreCmd.Flags().BoolVar(&mqRestoreAllowMoved, "allow-moved", false, "Accept a branch head that moved since the export")
	mqRestoreCmd.Flags().BoolVar(&mqRestoreDryRun, "dry-run", false, "Report the plan without creating anything")
	_ = mqRestoreCmd.MarkFlagRequired("from")
	mqCmd.AddCommand(mqRestoreCmd)
}

// mrRestoreRecord is one exported MR with its labels and dependencies.
type mrRestoreRecord struct {
	Database string
	Row      map[string]any
	Labels   []string
	Deps     []map[string]any
}

// mrRestoreLookups are the live facts a plan checks; injected for tests.
type mrRestoreLookups struct {
	exists       func(id string) (bool, error)
	sourceStatus func(id string) (status string, found bool, err error)
	remoteHead   func(branch string) (sha string, err error)
}

type mrRestorePlan struct {
	ID, Database, Title, Description, Status string
	Source, Branch, ExportedHead, RemoteHead string
	Assignee, Metadata                       string
	Priority                                 int
	Labels                                   []string
	Deps                                     []string // bd create --deps entries ('type:id')
	Dropped                                  []string // dependencies bd create cannot express
}

// restoreStatus: an in_progress MR with no live Refinery claim would never be
// picked up again (ListReadyMRs reads open only); any other non-closed status is kept.
func restoreStatus(status string) string {
	switch status {
	case "", "in_progress":
		return "open"
	}
	return status
}

// restoreDepEntry maps a wisp_dependencies row to a bd create --deps entry.
// A 'blocks' row means this MR depends on the target (bd: blocked-by:<id>).
func restoreDepEntry(dep map[string]any) (string, bool) {
	target := stringField(dep, "depends_on_issue_id")
	if target == "" {
		target = stringField(dep, "depends_on_wisp_id")
	}
	if target == "" {
		return "", false
	}
	switch kind := stringField(dep, "type"); kind {
	case "", "blocks":
		return "blocked-by:" + target, true
	default:
		return kind + ":" + target, true
	}
}

// metadataString renders the exported metadata column (JSON text or object).
func metadataString(v any) string {
	switch m := v.(type) {
	case string:
		return strings.TrimSpace(m)
	case nil:
		return ""
	default:
		b, err := json.Marshal(m)
		if err != nil {
			return ""
		}
		return string(b)
	}
}

func descriptionField(desc, key string) string {
	for _, line := range strings.Split(desc, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), key+":"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func stringField(row map[string]any, key string) string {
	if v, ok := row[key].(string); ok {
		return v
	}
	return ""
}

// planMRRestore applies every refusal before anything is written.
func planMRRestore(id string, rec *mrRestoreRecord, live mrRestoreLookups, allowMoved bool) (*mrRestorePlan, error) {
	if rec == nil {
		return nil, fmt.Errorf("%s is not in the archive's open-mr-wisps export at that commit", id)
	}
	exists, err := live.exists(id)
	if err != nil {
		return nil, fmt.Errorf("cannot check whether %s exists: %w", id, err)
	}
	if exists {
		return nil, fmt.Errorf("%s exists; nothing to restore", id)
	}
	desc := stringField(rec.Row, "description")
	p := &mrRestorePlan{
		ID: id, Database: rec.Database, Title: stringField(rec.Row, "title"), Description: desc,
		Status: restoreStatus(stringField(rec.Row, "status")), Source: descriptionField(desc, "source_issue"),
		Assignee: stringField(rec.Row, "assignee"), Metadata: metadataString(rec.Row["metadata"]),
		Branch: descriptionField(desc, "branch"), ExportedHead: descriptionField(desc, "commit_sha"),
		Priority: 2,
	}
	if v, ok := rec.Row["priority"].(float64); ok {
		p.Priority = int(v)
	}
	if p.Title == "" || p.Source == "" || p.Branch == "" {
		return nil, fmt.Errorf("%s export lacks title, source_issue or branch", id)
	}
	status, found, err := live.sourceStatus(p.Source)
	switch {
	case err != nil:
		return nil, fmt.Errorf("cannot read source %s: %w", p.Source, err)
	case !found:
		return nil, fmt.Errorf("source %s is missing", p.Source)
	case status == "closed":
		return nil, fmt.Errorf("source %s is closed; a closed source's MR is not restored", p.Source)
	}
	head, err := live.remoteHead(p.Branch)
	if err != nil {
		return nil, fmt.Errorf("cannot read origin/%s: %w", p.Branch, err)
	}
	if head == "" {
		return nil, fmt.Errorf("branch %s is not on origin", p.Branch)
	}
	p.RemoteHead = head
	if p.ExportedHead != "" && head != p.ExportedHead {
		if !allowMoved {
			return nil, fmt.Errorf("origin/%s is at %s but the MR was submitted at %s; use --allow-moved to accept",
				p.Branch, head, p.ExportedHead)
		}
		// The restored MR describes what origin holds now; the Refinery verifies it.
		moved := strings.Replace(p.Description, "commit_sha: "+p.ExportedHead, "commit_sha: "+head, 1)
		if moved == p.Description {
			return nil, fmt.Errorf("cannot rewrite commit_sha in %s's description to the moved head %s", id, head)
		}
		p.Description = moved
	}
	p.Labels = append(p.Labels, rec.Labels...)
	if !containsString(p.Labels, "gt:merge-request") {
		p.Labels = append(p.Labels, "gt:merge-request")
	}
	sort.Strings(p.Labels)
	for _, dep := range rec.Deps {
		if entry, ok := restoreDepEntry(dep); ok {
			p.Deps = append(p.Deps, entry)
		} else {
			p.Dropped = append(p.Dropped, fmt.Sprintf("%v", dep["depends_on_external"]))
		}
	}
	return p, nil
}

func containsString(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

// findMRInArchive reads {db}/open-mr-wisps*.jsonl at commit for every database directory.
func findMRInArchive(archive, commit, id string) (*mrRestoreRecord, error) {
	if !mqRestoreRecoveryRef.MatchString(commit) || strings.HasPrefix(commit, "-") {
		return nil, fmt.Errorf("invalid --from %q", commit)
	}
	tree, err := restoreGit(archive, "ls-tree", "--name-only", commit)
	if err != nil {
		return nil, fmt.Errorf("reading archive commit %s: %w", commit, err)
	}
	for _, db := range strings.Fields(tree) {
		rows, err := archiveRows(archive, commit, db+"/open-mr-wisps.jsonl")
		if err != nil {
			continue // a database exported before hq-2hz6kx has no such file
		}
		for _, row := range rows {
			if stringField(row, "id") != id {
				continue
			}
			rec := &mrRestoreRecord{Database: db, Row: row}
			// The labels carry holds; an unreadable labels or dependencies file refuses.
			labels, err := archiveRows(archive, commit, db+"/open-mr-wisp-labels.jsonl")
			if err != nil {
				return nil, fmt.Errorf("labels export unreadable at %s: %w", commit, err)
			}
			for _, l := range labels {
				if stringField(l, "issue_id") == id && stringField(l, "label") != "" {
					rec.Labels = append(rec.Labels, stringField(l, "label"))
				}
			}
			deps, err := archiveRows(archive, commit, db+"/open-mr-wisp-dependencies.jsonl")
			if err != nil {
				return nil, fmt.Errorf("dependencies export unreadable at %s: %w", commit, err)
			}
			for _, dep := range deps {
				if stringField(dep, "issue_id") == id {
					rec.Deps = append(rec.Deps, dep)
				}
			}
			return rec, nil
		}
	}
	return nil, nil
}

func archiveRows(archive, commit, path string) ([]map[string]any, error) {
	out, err := restoreGit(archive, "show", commit+":"+path)
	if err != nil {
		return nil, err
	}
	var rows []map[string]any
	scanner := bufio.NewScanner(strings.NewReader(out))
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var row map[string]any
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		rows = append(rows, row)
	}
	return rows, scanner.Err()
}

func restoreGit(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func runMQRestore(cmd *cobra.Command, args []string) error {
	id := strings.TrimSpace(args[0])
	townRoot, err := workspace.FindFromCwdOrError()
	if err != nil {
		return err
	}
	archive := mqRestoreArchive
	if archive == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		archive = filepath.Join(home, ".dolt-archive", "git")
	}
	rec, err := findMRInArchive(archive, mqRestoreFrom, id)
	if err != nil {
		return err
	}
	if rec == nil {
		return fmt.Errorf("%s is not in the archive's open-mr-wisps export at %s", id, mqRestoreFrom)
	}
	rigPath := filepath.Join(townRoot, rec.Database)
	repo := filepath.Join(rigPath, "mayor", "rig")
	bd := beads.New(rigPath)
	live := mrRestoreLookups{
		exists: func(id string) (bool, error) {
			_, err := bd.Show(id)
			if errors.Is(err, beads.ErrNotFound) {
				return false, nil
			}
			return err == nil, err
		},
		sourceStatus: func(id string) (string, bool, error) {
			issue, err := bd.Show(id)
			if errors.Is(err, beads.ErrNotFound) {
				return "", false, nil
			}
			if err != nil {
				return "", false, err
			}
			return issue.Status, true, nil
		},
		remoteHead: func(branch string) (string, error) {
			head, err := remoteBranchHead(repo, branch)
			if err != nil && strings.Contains(err.Error(), "origin has no single refs/heads/") {
				return "", nil // absent: refused as "not on origin"
			}
			return head, err
		},
	}
	plan, err := planMRRestore(id, rec, live, mqRestoreAllowMoved)
	if err != nil {
		return fmt.Errorf("refused: %w", err)
	}
	fmt.Printf("Restore %s into %s from archive %s@%s\n", plan.ID, plan.Database, archive, mqRestoreFrom)
	fmt.Printf("  source %s, branch %s @ %s (exported %s), status %s\n",
		plan.Source, plan.Branch, plan.RemoteHead, plan.ExportedHead, plan.Status)
	fmt.Printf("  labels %s; deps %s; assignee %q; metadata %d bytes\n",
		strings.Join(plan.Labels, ","), strings.Join(plan.Deps, ","), plan.Assignee, len(plan.Metadata))
	if len(plan.Dropped) > 0 {
		fmt.Printf("  not restorable (external dependencies): %s\n", strings.Join(plan.Dropped, ", "))
	}
	if mqRestoreDryRun {
		fmt.Println("Dry run: nothing created.")
		return nil
	}
	// One call: status, labels (holds), metadata and dependencies exist from the
	// first instant, so the Refinery never sees an open, unheld copy.
	if _, err := bd.CreateWithID(plan.ID, beads.CreateOptions{
		Title: plan.Title, Labels: plan.Labels, Priority: plan.Priority, Description: plan.Description,
		Ephemeral: true, Rig: plan.Database, Status: plan.Status, Assignee: plan.Assignee,
		Metadata: plan.Metadata, Deps: plan.Deps,
	}); err != nil {
		return fmt.Errorf("creating %s: %w", plan.ID, err)
	}
	_ = bd.AddComment(plan.Source, fmt.Sprintf("MR %s restored from the JSONL archive at %s (gt mq restore)", plan.ID, mqRestoreFrom))
	fmt.Printf("Restored %s.\n", plan.ID)
	return nil
}
