package asyncpreflight

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hq-57ol36: the rebase record round-trips through the marker and the MR
// description; markers and MRs written before it still parse, with a zero record.
func TestRebaseRecordRoundTrip(t *testing.T) {
	src := "kasb-x.1"
	head := strings.Repeat("b", 40)
	records := []RebaseRecord{
		{Rebased: true, From: strings.Repeat("a", 40), Onto: strings.Repeat("e", 40), Behind: 7},
		{Behind: 2, SkippedReason: "prior push checkpoint exists but no pushed tip is recorded to lease against"},
		{Behind: 1, SkippedReason: "multi\nline: reason"},
	}
	for _, rec := range records {
		rig := t.TempDir()
		m, path, reused, err := Prepare(StartRequest{RigPath: rig, Rig: "kasb_core", Source: src, Branch: "b", Head: head, Worktree: "/w",
			Prefix: []string{"python3", "preflight.py", "run"}, Args: []string{"--requirement", "R", "--acceptance-test", "A"}, Now: time.Now(), Rebase: rec})
		if err != nil || reused {
			t.Fatalf("Prepare: reused=%v err=%v", reused, err)
		}
		if m.RebaseRecord != rec {
			t.Fatalf("prepared %+v, want %+v", m.RebaseRecord, rec)
		}
		loaded, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		want := rec
		want.SkippedReason = oneLine(want.SkippedReason) // MR lines are single-line
		if loaded.RebaseRecord != rec {
			t.Fatalf("marker %+v, want %+v", loaded.RebaseRecord, rec)
		}
		desc := "branch: b\nsource_issue: " + src + "\ncommit_sha: " + head + DescriptionFields(path) + rec.DescriptionFields()
		f := ParseMRFields(desc)
		if f.Rebase != want || f.Source != src || f.CommitSHA != head || f.RunPath != path || f.ReceiptTag != "pending" {
			t.Fatalf("MR fields %+v, want rebase %+v", f, want)
		}
		if rec.Summary() == "" || strings.Contains(rec.Summary(), "\n") {
			t.Fatalf("summary must be one line: %q", rec.Summary())
		}
	}
	if (RebaseRecord{}).DescriptionFields() != "" {
		t.Fatal("a zero record writes no MR lines")
	}
}

func TestRebaseRecordOlderMarkerAndMRParse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kasb-x.1--"+strings.Repeat("c", 40)+".json")
	old := `{"schema_version":1,"rig":"kasb_core","source_bead_id":"kasb-x.1","branch":"b","head_sha":"` + strings.Repeat("c", 40) +
		`","worktree":"/w","command":["x"],"receipt_path":"r","receipt_copy":"rc","log":"l","status":"passed","created_at":"2026-12-01T00:00:00Z"}`
	if err := os.WriteFile(path, []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if !m.RebaseRecord.IsZero() || m.Status != StatusPassed {
		t.Fatalf("older marker: %+v", m)
	}
	f := ParseMRFields("branch: b\nsource_issue: kasb-x.1\ncommit_sha: abc\npreflight_receipt: pending\npreflight_run: /x.json")
	if !f.Rebase.IsZero() || f.Source != "kasb-x.1" || f.RunPath != "/x.json" {
		t.Fatalf("older MR: %+v", f)
	}
	// Re-saving an older marker adds no rebase keys.
	if err := Save(path, m); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), "rebase") {
		t.Fatalf("zero record serialized: %s", raw)
	}
}
