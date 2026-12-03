package cmd

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const restoreHead = "99b113ea5aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func restoreRecord() *mrRestoreRecord {
	return &mrRestoreRecord{Database: "kasb_core", Row: map[string]any{
		"id": "kasb-wisp-udk7xw", "title": "Merge: kasb-tw17l.12", "status": "open", "priority": float64(1),
		"description": "branch: polecat/synth/kasb-tw17l.12+mx7egslr\ntarget: main\nsource_issue: kasb-tw17l.12\ncommit_sha: " + restoreHead,
	}, Labels: []string{"gt:merge-request"}}
}

func restoreLive(exists bool, source string, head string) mrRestoreLookups {
	return mrRestoreLookups{
		exists: func(string) (bool, error) { return exists, nil },
		sourceStatus: func(string) (string, bool, error) {
			if source == "" {
				return "", false, nil
			}
			return source, true, nil
		},
		remoteHead: func(string) (string, error) { return head, nil },
	}
}

func TestPlanMRRestoreRefusals(t *testing.T) {
	cases := []struct {
		name       string
		rec        *mrRestoreRecord
		live       mrRestoreLookups
		allowMoved bool
		want       string
	}{
		{"not in export", nil, restoreLive(false, "in_progress", restoreHead), false, "not in the archive"},
		{"id exists", restoreRecord(), restoreLive(true, "in_progress", restoreHead), false, "exists; nothing to restore"},
		{"source missing", restoreRecord(), restoreLive(false, "", restoreHead), false, "is missing"},
		{"source closed", restoreRecord(), restoreLive(false, "closed", restoreHead), false, "is closed"},
		{"branch gone", restoreRecord(), restoreLive(false, "in_progress", ""), false, "not on origin"},
		{"head moved", restoreRecord(), restoreLive(false, "in_progress", "abc"), false, "--allow-moved"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := planMRRestore("kasb-wisp-udk7xw", tc.rec, tc.live, tc.allowMoved)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want refusal containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestRestoreStatusMapsInProgressToOpen(t *testing.T) {
	for in, want := range map[string]string{"in_progress": "open", "": "open", "open": "open", "blocked": "blocked"} {
		if got := restoreStatus(in); got != want {
			t.Errorf("restoreStatus(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPlanMRRestoreLookupErrorsRefuse(t *testing.T) {
	live := restoreLive(false, "in_progress", restoreHead)
	live.exists = func(string) (bool, error) { return false, errors.New("dolt down") }
	if _, err := planMRRestore("x", restoreRecord(), live, false); err == nil {
		t.Fatal("an unreadable existence check must refuse")
	}
	live = restoreLive(false, "in_progress", restoreHead)
	live.remoteHead = func(string) (string, error) { return "", errors.New("auth") }
	if _, err := planMRRestore("x", restoreRecord(), live, false); err == nil {
		t.Fatal("an unreadable origin must refuse")
	}
	live = restoreLive(false, "in_progress", restoreHead)
	live.sourceStatus = func(string) (string, bool, error) { return "", false, errors.New("dolt down") }
	if _, err := planMRRestore("x", restoreRecord(), live, false); err == nil {
		t.Fatal("an unreadable source must refuse")
	}
	bare := restoreRecord()
	bare.Row["description"] = "target: main"
	if _, err := planMRRestore("x", bare, restoreLive(false, "in_progress", restoreHead), false); err == nil ||
		!strings.Contains(err.Error(), "lacks title, source_issue or branch") {
		t.Fatalf("an export without source and branch must refuse: %v", err)
	}
}

func TestPlanMRRestoreAcceptsALiveParkedMR(t *testing.T) {
	rec := restoreRecord()
	rec.Row["status"] = "blocked"
	rec.Row["assignee"] = "kasb_core/refinery"
	rec.Row["metadata"] = `{"delivery_recovery":"{}","correction_reason":"x"}`
	rec.Labels = []string{"needs-repair"}
	rec.Deps = []map[string]any{
		{"issue_id": "kasb-wisp-udk7xw", "depends_on_issue_id": "kasb-tw17l.11", "type": "blocks"},
		{"issue_id": "kasb-wisp-udk7xw", "depends_on_wisp_id": "kasb-wisp-q", "type": "related"},
		{"issue_id": "kasb-wisp-udk7xw", "depends_on_external": "external:hq:hq-1", "type": "tracks"},
	}
	plan, err := planMRRestore("kasb-wisp-udk7xw", rec, restoreLive(false, "in_progress", restoreHead), false)
	if err != nil {
		t.Fatalf("unexpected refusal: %v", err)
	}
	if plan.Source != "kasb-tw17l.12" || plan.Branch != "polecat/synth/kasb-tw17l.12+mx7egslr" || plan.Priority != 1 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	// Holds, metadata and typed dependencies survive; a blocked MR stays blocked.
	if plan.Status != "blocked" || plan.Assignee != "kasb_core/refinery" || !strings.Contains(plan.Metadata, "delivery_recovery") ||
		strings.Join(plan.Labels, ",") != "gt:merge-request,needs-repair" ||
		strings.Join(plan.Deps, ",") != "blocked-by:kasb-tw17l.11,related:kasb-wisp-q" || len(plan.Dropped) != 1 {
		t.Fatalf("unexpected restore detail: %+v", plan)
	}
	moved, err := planMRRestore("kasb-wisp-udk7xw", restoreRecord(), restoreLive(false, "open", "abc"), true)
	if err != nil || moved.RemoteHead != "abc" || !strings.Contains(moved.Description, "commit_sha: abc") ||
		strings.Contains(moved.Description, restoreHead) {
		t.Fatalf("--allow-moved should accept and describe the new head: %v %+v", err, moved)
	}
}

func TestFindMRInArchiveReadsTheCommittedExport(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	run("init", "-q")
	run("config", "user.email", "t@t")
	run("config", "user.name", "t")
	db := filepath.Join(dir, "kasb_core")
	if err := os.MkdirAll(db, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(db, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("open-mr-wisps.jsonl", `{"id":"kasb-wisp-a","title":"Merge: a","status":"open","description":"branch: b\nsource_issue: s"}`+"\n"+
		`{"id":"kasb-wisp-udk7xw","title":"Merge: kasb-tw17l.12","status":"blocked","description":"branch: x"}`+"\n")
	write("open-mr-wisp-labels.jsonl", `{"issue_id":"kasb-wisp-udk7xw","label":"gt:merge-request"}`+"\n"+`{"issue_id":"kasb-wisp-a","label":"other"}`+"\n")
	write("open-mr-wisp-dependencies.jsonl", `{"issue_id":"kasb-wisp-udk7xw","depends_on_wisp_id":"kasb-wisp-z"}`+"\n")
	run("add", ".")
	run("commit", "-q", "-m", "backup")
	rec, err := findMRInArchive(dir, "HEAD", "kasb-wisp-udk7xw")
	if err != nil || rec == nil {
		t.Fatalf("want record, got %v %v", rec, err)
	}
	if rec.Database != "kasb_core" || stringField(rec.Row, "status") != "blocked" ||
		strings.Join(rec.Labels, ",") != "gt:merge-request" || len(rec.Deps) != 1 {
		t.Fatalf("unexpected record: %+v", rec)
	}
	if missing, err := findMRInArchive(dir, "HEAD", "kasb-wisp-nope"); err != nil || missing != nil {
		t.Fatalf("absent id: %v %v", missing, err)
	}
	for _, bad := range []string{"--upload-pack=x", "-HEAD", "HEAD;rm"} {
		if _, err := findMRInArchive(dir, bad, "kasb-wisp-a"); err == nil || !strings.Contains(err.Error(), "invalid --from") {
			t.Fatalf("--from %q must be refused as invalid: %v", bad, err)
		}
	}
	if err := os.WriteFile(filepath.Join(db, "open-mr-wisp-labels.jsonl"), []byte("{not json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("commit", "-qam", "corrupt labels")
	if _, err := findMRInArchive(dir, "HEAD", "kasb-wisp-udk7xw"); err == nil {
		t.Fatal("an unreadable labels export must refuse rather than drop holds")
	}
}
