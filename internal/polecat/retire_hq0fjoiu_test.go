package polecat

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// hq-0fjoiu: kasb_core retired 0 of 29 polecat directories on 7 Dec.

// useBareOrigin points the fixture's origin at a separate bare repository, so
// a branch is "on origin" only when it was pushed there.
func useBareOrigin(t *testing.T, f *retirementFixture) string {
	t.Helper()
	bare := filepath.Join(t.TempDir(), "origin.git")
	retirementGit(t, f.repo, "init", "--bare", bare)
	retirementGit(t, f.repo, "remote", "set-url", "origin", bare)
	retirementGit(t, f.repo, "push", "-q", "origin", "main")
	return bare
}

// commitUnlanded adds a worker commit that is not on origin/main.
func commitUnlanded(t *testing.T, f *retirementFixture, content string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.clone, "product.txt"), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	retirementGit(t, f.clone, "add", "product.txt")
	retirementGit(t, f.clone, "commit", "-q", "-m", "unlanded "+content)
	return retirementGit(t, f.clone, "rev-parse", "HEAD")
}

const fixtureBranch = "polecat/toast/gt-task+old"

func pushWorkerBranch(t *testing.T, f *retirementFixture) {
	t.Helper()
	retirementGit(t, f.clone, "push", "-q", "origin", "HEAD:refs/heads/"+fixtureBranch)
}

// injectEXDEV makes the evidence move fail as it does across volumes.
func injectEXDEV(t *testing.T) *int {
	t.Helper()
	calls := 0
	orig := retireRename
	retireRename = func(oldPath, newPath string) error {
		if filepath.Base(oldPath) == ".delivery" && filepath.Base(newPath) == "delivery" {
			calls++
			return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: syscall.EXDEV}
		}
		return orig(oldPath, newPath)
	}
	t.Cleanup(func() { retireRename = orig })
	return &calls
}

// Item 1: a cross-device archive is copied, verified, and the worktree removed.
func TestRetireCopiesEvidenceAcrossDevices(t *testing.T) {
	f := newRetirementFixture(t)
	calls := injectEXDEV(t)
	delivery := filepath.Join(f.clone, ".delivery")
	if err := os.MkdirAll(filepath.Join(delivery, "runs", "sealed"), 0700); err != nil {
		t.Fatal(err)
	}
	receipt := filepath.Join(delivery, "receipt.json")
	if err := os.WriteFile(receipt, []byte(`{"status":"passed"}`), 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(delivery, "runs", "sealed", "log.txt"), []byte("log"), 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("receipt.json", filepath.Join(delivery, "latest")); err != nil {
		t.Fatal(err)
	}
	old := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err := os.Chtimes(receipt, old, old); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(delivery, "runs", "sealed"), 0500); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(delivery, "runs"), old, old); err != nil {
		t.Fatal(err)
	}

	r, err := f.manager.RetireMerged("toast", false)
	if err != nil || r.Status != "retired" {
		t.Fatalf("cross-device retirement: %+v %v", r, err)
	}
	if *calls != 1 {
		t.Fatalf("rename attempts = %d", *calls)
	}
	if _, err := os.Stat(filepath.Dir(f.clone)); !os.IsNotExist(err) {
		t.Fatal("worker directory was not released")
	}
	saved := filepath.Join(r.Archive, "delivery")
	info, err := os.Stat(filepath.Join(saved, "receipt.json"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0640 || !info.ModTime().Equal(old) {
		t.Fatalf("mode/mtime not preserved: %v %v", info.Mode(), info.ModTime())
	}
	if data, _ := os.ReadFile(filepath.Join(saved, "runs", "sealed", "log.txt")); string(data) != "log" {
		t.Fatal("nested evidence missing")
	}
	if dir, _ := os.Stat(filepath.Join(saved, "runs", "sealed")); dir.Mode().Perm() != 0500 {
		t.Fatalf("directory mode not preserved: %v", dir.Mode())
	}
	if dir, _ := os.Stat(filepath.Join(saved, "runs")); !dir.ModTime().Equal(old) {
		t.Fatalf("directory mtime not preserved: %v", dir.ModTime())
	}
	if link, err := os.Readlink(filepath.Join(saved, "latest")); err != nil || link != "receipt.json" {
		t.Fatalf("symlink not preserved: %q %v", link, err)
	}
	// Let t.TempDir clean the read-only copy.
	_ = os.Chmod(filepath.Join(saved, "runs", "sealed"), 0700)
}

// Item 1: when the worktree cannot be removed after a copy, the duplicate copy
// is dropped and the source stays in place.
func TestRetireDropsCopyWhenWorktreeRemovalFails(t *testing.T) {
	f := newRetirementFixture(t)
	injectEXDEV(t)
	delivery := filepath.Join(f.clone, ".delivery")
	if err := os.MkdirAll(delivery, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(delivery, "receipt.json"), []byte("kept"), 0600); err != nil {
		t.Fatal(err)
	}
	// A locked worktree needs --force twice: WorktreeRemove fails.
	retirementGit(t, f.repo, "worktree", "lock", f.clone)
	r, err := f.manager.RetireMerged("toast", false)
	if err == nil || r.Status == "retired" {
		t.Fatalf("locked worktree retired: %+v %v", r, err)
	}
	if data, err := os.ReadFile(filepath.Join(delivery, "receipt.json")); err != nil || string(data) != "kept" {
		t.Fatal("source evidence lost")
	}
	archives, _ := filepath.Glob(filepath.Join(filepath.Dir(filepath.Dir(filepath.Dir(f.clone))), ".runtime", "polecat-retirements", "toast", "*", "delivery"))
	if len(archives) != 0 {
		t.Fatalf("duplicate copy left behind: %v", archives)
	}
	retirementGit(t, f.repo, "worktree", "unlock", f.clone)
}

// Item 3: a pushed-but-unlanded branch whose source left the worker retires,
// and the receipt names the branch and head to recover it from.
func TestRetireAcceptsPushedBranchWhenSourceLeftWorker(t *testing.T) {
	cases := []struct {
		name, status, assignee, disposition string
	}{
		{"source closed", "closed", "", "terminal"},
		{"source released", "open", "", "released"},
		{"source re-slung", "in_progress", "testrig/polecats/nux", "reslung:testrig/polecats/nux"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRetirementFixture(t)
			useBareOrigin(t, f)
			head := commitUnlanded(t, f, "pushed")
			pushWorkerBranch(t, f)
			f.model["sourceStatus"] = tc.status
			f.model["sourceAssignee"] = tc.assignee
			f.save(t)
			r, err := f.manager.RetireMerged("toast", true)
			if err != nil || r.Status != "eligible" {
				t.Fatalf("dry run: %+v %v", r, err)
			}
			if r.PreservedBy != "origin_branch" || r.RemoteBranch != "origin/"+fixtureBranch || r.Head != head || r.SourceDisposition != tc.disposition {
				t.Fatalf("receipt facts: %+v", r)
			}
			r, err = f.manager.RetireMerged("toast", false)
			if err != nil || r.Status != "retired" {
				t.Fatalf("retire: %+v %v", r, err)
			}
			data, err := os.ReadFile(filepath.Join(r.Archive, "retirement.json"))
			if err != nil {
				t.Fatal(err)
			}
			var evidence struct {
				Retirement Retirement `json:"retirement"`
			}
			if err := json.Unmarshal(data, &evidence); err != nil {
				t.Fatal(err)
			}
			if evidence.Retirement.Branch != fixtureBranch || evidence.Retirement.Head != head || evidence.Retirement.RemoteBranch == "" {
				t.Fatalf("evidence lacks recovery facts: %+v", evidence.Retirement)
			}
		})
	}
}

// Item 3: anything not pushed at HEAD, or whose source is still the worker's
// (or of unknown ownership), keeps the original refusal.
func TestRetireRefusesUnpushedOrOwnedWork(t *testing.T) {
	cases := []struct {
		name   string
		change func(*testing.T, *retirementFixture)
		reason string
	}{
		{"never pushed", func(t *testing.T, f *retirementFixture) {
			commitUnlanded(t, f, "local")
		}, "commits not represented on origin/main; branch not on origin"},
		{"origin behind HEAD", func(t *testing.T, f *retirementFixture) {
			commitUnlanded(t, f, "one")
			pushWorkerBranch(t, f)
			commitUnlanded(t, f, "two")
		}, "commits not represented on origin/main; origin/" + fixtureBranch + " is at"},
		{"source assigned to this worker", func(t *testing.T, f *retirementFixture) {
			commitUnlanded(t, f, "mine")
			pushWorkerBranch(t, f)
			f.model["sourceStatus"] = "open"
			f.model["sourceAssignee"] = "testrig/polecats/toast"
		}, "source is not terminal: gt-task (status=open, assigned to this worker)"},
		{"source hooked, owner unknown", func(t *testing.T, f *retirementFixture) {
			commitUnlanded(t, f, "hooked")
			pushWorkerBranch(t, f)
			f.model["sourceStatus"] = "hooked"
		}, "owner unknown"},
		{"source held by a human", func(t *testing.T, f *retirementFixture) {
			commitUnlanded(t, f, "human")
			pushWorkerBranch(t, f)
			f.model["sourceStatus"] = "open"
			f.model["sourceAssignee"] = "greg"
		}, "assignee=greg"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRetirementFixture(t)
			useBareOrigin(t, f)
			tc.change(t, f)
			f.save(t)
			r, err := f.manager.RetireMerged("toast", false)
			if err != nil || r.Status != "retained" || !strings.Contains(r.Reason, tc.reason) {
				t.Fatalf("want retained %q, got %+v %v", tc.reason, r, err)
			}
			if _, err := os.Stat(f.clone); err != nil {
				t.Fatal("work removed")
			}
		})
	}
}

// Item 5: with no running session, agent_state=working is not-working when
// its hook bead is terminal, released (open, unassigned) or re-slung to a
// different polecat. Every other check still applies.
func TestRetireStaleWorkingAgentState(t *testing.T) {
	for _, tc := range []struct{ name, status, assignee, disposition string }{
		{"terminal hook", "closed", "", "terminal"},
		{"released hook", "open", "", "released"},
		{"re-slung hook", "hooked", "testrig/polecats/nux", "reslung:testrig/polecats/nux"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRetirementFixture(t)
			f.fields.AgentState = "working"
			f.fields.HookBead = "gt-task"
			f.model["sourceStatus"] = tc.status
			f.model["sourceAssignee"] = tc.assignee
			f.save(t)
			r, err := f.manager.RetireMerged("toast", false)
			if err != nil || r.Status != "retired" || r.StaleWorkingHook != "gt-task" || r.HookDisposition != tc.disposition {
				t.Fatalf("stale working not retired: %+v %v", r, err)
			}
		})
	}
	t.Run("released hook, pushed branch", func(t *testing.T) {
		// nitro/thunder on 7 Dec: hook open and unassigned, work pushed at HEAD.
		f := newRetirementFixture(t)
		useBareOrigin(t, f)
		head := commitUnlanded(t, f, "nitro")
		pushWorkerBranch(t, f)
		f.fields.AgentState = "working"
		f.fields.HookBead = "gt-task"
		f.model["sourceStatus"] = "open"
		f.save(t)
		r, err := f.manager.RetireMerged("toast", false)
		if err != nil || r.Status != "retired" || r.PreservedBy != "origin_branch" || r.Head != head || r.HookDisposition != "released" {
			t.Fatalf("%+v %v", r, err)
		}
	})
	t.Run("released hook, unpushed work", func(t *testing.T) {
		f := newRetirementFixture(t)
		useBareOrigin(t, f)
		commitUnlanded(t, f, "local only")
		f.fields.AgentState = "working"
		f.fields.HookBead = "gt-task"
		f.model["sourceStatus"] = "open"
		f.save(t)
		r, err := f.manager.RetireMerged("toast", false)
		if err != nil || r.Status != "retained" || !strings.Contains(r.Reason, "commits not represented") {
			t.Fatalf("%+v %v", r, err)
		}
	})
	for _, tc := range []struct{ name, hook, status, assignee, reason string }{
		{"hook still this worker's", "gt-task", "in_progress", "testrig/polecats/toast", "agent_state=working hook_bead=gt-task status=in_progress (status=in_progress, assigned to this worker)"},
		{"hook in progress, owner unknown", "gt-task", "in_progress", "", "agent_state=working hook_bead=gt-task status=in_progress (status=in_progress, owner unknown)"},
		// hq-mepel8: an empty hook now goes to the dormant predicate, which
		// still refuses here (the agent bead carries no updated_at).
		{"empty hook", "", "closed", "", "agent_state=working: dormant activity unknown: agent updated_at=<unknown>"},
		{"unreadable hook", "gt-unknown", "closed", "", "agent_state=working hook_bead=gt-unknown status=lookup_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRetirementFixture(t)
			f.fields.AgentState = "working"
			f.fields.HookBead = tc.hook
			f.model["sourceStatus"] = tc.status
			f.model["sourceAssignee"] = tc.assignee
			f.save(t)
			r, err := f.manager.RetireMerged("toast", false)
			if err != nil || r.Status != "retained" || r.Reason != tc.reason {
				t.Fatalf("want %q: %+v %v", tc.reason, r, err)
			}
		})
	}
	t.Run("live session: a stale working state is never idle-clean", func(t *testing.T) {
		f := newRetirementFixture(t)
		f.fields.AgentState = "working"
		f.fields.HookBead = "gt-task"
		f.model["session"] = true
		for _, status := range []string{"open", "closed"} { // released, terminal (chrome)
			f.model["sourceStatus"] = status
			f.save(t)
			if r, _, err := f.manager.InspectIdleClean("toast"); err != nil || r.Status != "retained" || !strings.Contains(r.Reason, "idle cap: done or idle only") {
				t.Fatalf("%s hook: stale working counted idle-clean: %+v %v", status, r, err)
			}
		}
	})
	t.Run("done with a hook still refuses", func(t *testing.T) {
		f := newRetirementFixture(t)
		f.fields.HookBead = "gt-task"
		f.save(t)
		if r, _ := f.manager.RetireMerged("toast", false); r.Status != "retained" {
			t.Fatalf("%+v", r)
		}
	})
}

// Item 6: the gt-written target_clean_counter beside the checkout is known.
func TestRetireAllowsTargetCleanCounterSibling(t *testing.T) {
	f := newRetirementFixture(t)
	parent := filepath.Dir(f.clone)
	if err := writeTargetCleanCounter(parent, 4); err != nil {
		t.Fatal(err)
	}
	r, err := f.manager.RetireMerged("toast", false)
	if err != nil || r.Status != "retired" {
		t.Fatalf("counter sibling blocked retirement: %+v %v", r, err)
	}
	if _, err := os.Stat(parent); !os.IsNotExist(err) {
		t.Fatal("parent not removed")
	}

	t.Run("counter that is not a file", func(t *testing.T) {
		f := newRetirementFixture(t)
		if err := os.MkdirAll(filepath.Join(filepath.Dir(f.clone), targetCleanCounterName, "x"), 0700); err != nil {
			t.Fatal(err)
		}
		r, err := f.manager.RetireMerged("toast", false)
		if err != nil || r.Status != "retained" || !strings.Contains(r.Reason, "unrecognized worker sibling") {
			t.Fatalf("%+v %v", r, err)
		}
	})
}

// Item 4: InspectIdleClean sees past a live session; RetireMerged does not.
func TestInspectIdleCleanIgnoresOnlyTheSession(t *testing.T) {
	f := newRetirementFixture(t)
	f.model["session"] = true
	f.save(t)
	r, running, err := f.manager.InspectIdleClean("toast")
	if err != nil || !running || r.Status != "eligible" {
		t.Fatalf("idle-clean probe: %+v running=%v %v", r, running, err)
	}
	if r, _ := f.manager.RetireMerged("toast", false); r.Status != "retained" || r.Reason != "session_state=running" {
		t.Fatalf("retire must still refuse a live session: %+v", r)
	}
	f.model["sourceStatus"] = "in_progress"
	f.model["sourceAssignee"] = "testrig/polecats/toast"
	f.save(t)
	if r, _, _ := f.manager.InspectIdleClean("toast"); r.Status != "retained" {
		t.Fatalf("working polecat counted idle-clean: %+v", r)
	}
	// Work the agent started (anything not its own stack) retains it.
	f.model["sourceStatus"] = "closed"
	f.model["sourceAssignee"] = ""
	f.model["openFile"] = filepath.Join(f.clone, "pytest-cache")
	f.save(t)
	if r, _, _ := f.manager.InspectIdleClean("toast"); r.Status != "retained" || !strings.Contains(r.Reason, "live_process_in_worktree") {
		t.Fatalf("sandbox process ignored by idle probe: %+v", r)
	}
}

func TestIdleCleanExcessPicksLeastRecentlyActive(t *testing.T) {
	base := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	c := []IdleCleanCandidate{
		{"d", base.Add(4 * time.Hour)}, {"a", base.Add(1 * time.Hour)},
		{"c", base.Add(3 * time.Hour)}, {"b", base.Add(2 * time.Hour)}, {"e", base.Add(5 * time.Hour)},
	}
	got := IdleCleanExcess(c, 3)
	if len(got) != 2 || got[0].Worker != "a" || got[1].Worker != "b" {
		t.Fatalf("%+v", got)
	}
	if IdleCleanExcess(c, 5) != nil || IdleCleanExcess(c, -1) != nil {
		t.Fatal("no excess expected")
	}
	if len(IdleCleanExcess(c, 0)) != 5 {
		t.Fatal("keep 0 retires all")
	}
}

func TestMaxIdleCleanForTown(t *testing.T) {
	town := t.TempDir()
	if got := MaxIdleCleanForTown(town); got != -1 || DefaultMaxIdleClean != -1 {
		t.Fatalf("default must be off: %d", got)
	}
	if err := os.MkdirAll(filepath.Join(town, "settings"), 0755); err != nil {
		t.Fatal(err)
	}
	for raw, want := range map[string]int{`{"polecat":{"max_idle_clean":5}}`: 5, `{"polecat":{"max_idle_clean":0}}`: 0, `{"polecat":{"max_idle_clean":-1}}`: -1, `{"polecat":{}}`: -1} {
		if err := os.WriteFile(filepath.Join(town, "settings", "config.json"), []byte(raw), 0644); err != nil {
			t.Fatal(err)
		}
		if got := MaxIdleCleanForTown(town); got != want {
			t.Fatalf("%s: got %d want %d", raw, got, want)
		}
	}
}

func TestFindIdlePolecatExcluding(t *testing.T) {
	f := newRetirementFixture(t)
	if p, err := f.manager.FindIdlePolecatExcluding(nil); err != nil || p == nil || p.Name != "toast" {
		t.Fatalf("%+v %v", p, err)
	}
	if p, err := f.manager.FindIdlePolecatExcluding(map[string]bool{"toast": true}); err != nil || p != nil {
		t.Fatalf("excluded candidate returned: %+v %v", p, err)
	}
}

// Review of hq-0fjoiu: whenever work survives only on origin, the source
// gets one comment naming the branch and head (deduplicated); a closed source
// is also flagged for a landing check.
func TestRetireNotesPushedBranchOnSource(t *testing.T) {
	for _, tc := range []struct {
		name, status, assignee string
		landingCheck           bool
	}{
		{"released", "open", "", false},
		{"re-slung", "in_progress", "testrig/polecats/nux", false},
		{"terminal but not on target (raider)", "closed", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRetirementFixture(t)
			useBareOrigin(t, f)
			head := commitUnlanded(t, f, "pushed "+tc.name)
			pushWorkerBranch(t, f)
			f.model["sourceStatus"] = tc.status
			f.model["sourceAssignee"] = tc.assignee
			f.model["comments"] = []any{}
			f.save(t)
			r, err := f.manager.RetireMerged("toast", false)
			if err != nil || r.Status != "retired" || r.SourceNote != "added" {
				t.Fatalf("%+v %v", r, err)
			}
			data, _ := os.ReadFile(f.modelFile)
			var model map[string]any
			if err := json.Unmarshal(data, &model); err != nil {
				t.Fatal(err)
			}
			comments, _ := model["comments"].([]any)
			if len(comments) != 1 {
				t.Fatalf("comments: %v", comments)
			}
			text := comments[0].(map[string]any)["text"].(string)
			if !strings.Contains(text, "origin/"+fixtureBranch+" @"+head) || !strings.Contains(text, retiredBranchMarker(fixtureBranch, head)) {
				t.Fatalf("comment: %q", text)
			}
			if got := strings.Contains(text, "check the landing"); got != tc.landingCheck {
				t.Fatalf("landing check = %v: %q", got, text)
			}
			if got := f.manager.noteRetiredBranchOnSource(r); got != "present" {
				t.Fatalf("second note: %q", got)
			}
		})
	}
}

func TestRetireDoesNotNoteMergedWork(t *testing.T) {
	f := newRetirementFixture(t) // merged on target, source closed
	r, err := f.manager.RetireMerged("toast", false)
	if err != nil || r.Status != "retired" || r.SourceNote != "" {
		t.Fatalf("%+v %v", r, err)
	}
}
