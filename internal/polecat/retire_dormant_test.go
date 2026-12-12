package polecat

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/session"
	"github.com/steveyegge/gastown/internal/templates"
)

// newDormantFixture is an abandoned worker (hq-mepel8): agent_state=working
// with an empty hook, no session, a released (open, unassigned) source, a
// clean checkout whose unlanded HEAD is pushed to a separate bare origin, and
// no activity for three hours.
func newDormantFixture(t *testing.T) *retirementFixture {
	t.Helper()
	f := newRetirementFixture(t)
	useBareOrigin(t, f)
	shiftDormantClock(t, 3*time.Hour)
	f.fields.AgentState = "working"
	f.fields.CleanupStatus = ""
	f.model["sourceStatus"] = "open"
	f.model["updatedAt"] = time.Now().UTC().Format(time.RFC3339)
	commitUnlanded(t, f, "abandoned")
	pushWorkerBranch(t, f)
	f.save(t)
	return f
}

// shiftDormantClock makes everything the fixture just wrote look d old.
func shiftDormantClock(t *testing.T, d time.Duration) {
	t.Helper()
	previous := dormantNow
	dormantNow = func() time.Time { return time.Now().Add(d) }
	t.Cleanup(func() { dormantNow = previous })
}

func dormantModel(t *testing.T, f *retirementFixture) (string, []string) {
	t.Helper()
	data, err := os.ReadFile(f.modelFile)
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Description string   `json:"description"`
		History     []string `json:"history"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	return m.Description, m.History
}

func assertDormantRetired(t *testing.T, f *retirementFixture, r Retirement, err error) {
	t.Helper()
	if err != nil || r.Status != "retired" || !r.Dormant || r.LastActivity == "" {
		t.Fatalf("dormant retirement: %+v %v", r, err)
	}
	if _, err := os.Stat(filepath.Dir(f.clone)); !os.IsNotExist(err) {
		t.Fatal("dormant sandbox was not released")
	}
	_, history := dormantModel(t, f)
	if len(history) == 0 {
		t.Fatal("agent bead was never updated")
	}
	// The compare-and-set idle/clean write precedes removal; the standard
	// post-retirement reset follows it.
	first := beads.ParseAgentFields(history[0])
	if first.AgentState != "idle" || first.CleanupStatus != "clean" {
		t.Fatalf("first agent write = state %q cleanup %q, want idle/clean", first.AgentState, first.CleanupStatus)
	}
	data, err := os.ReadFile(filepath.Join(r.Archive, "retirement.json"))
	if err != nil || !strings.Contains(string(data), `"dormant": true`) {
		t.Fatalf("evidence does not record dormant retirement: %s %v", data, err)
	}
}

func TestRetireDormantWorkerMarksIdleCleanThenRetires(t *testing.T) {
	f := newDormantFixture(t)
	r, err := f.manager.RetireMerged("toast", true)
	if err != nil || r.Status != "eligible" || !r.Dormant || r.ForeignBranch || r.PreservedBy != "origin_branch" {
		t.Fatalf("dry run: %+v %v", r, err)
	}
	if _, history := dormantModel(t, f); len(history) != 0 {
		t.Fatalf("dry run wrote the agent bead: %v", history)
	}
	r, err = f.manager.RetireMerged("toast", false)
	assertDormantRetired(t, f, r, err)
	retirementGit(t, f.repo, "rev-parse", "refs/heads/"+fixtureBranch)
}

// excludeInRepo adds ignore patterns without touching the tracked .gitignore.
func excludeInRepo(t *testing.T, f *retirementFixture, patterns ...string) {
	t.Helper()
	path := filepath.Join(f.repo, ".git", "info", "exclude")
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(strings.Join(patterns, "\n")+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
}

func writeSandboxFile(t *testing.T, f *retirementFixture, rel, content string) {
	t.Helper()
	path := filepath.Join(f.clone, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

// commitPushed commits files on the worker branch and pushes it, so the
// dormant fixture stays clean and preserved.
func commitPushed(t *testing.T, f *retirementFixture, files ...string) {
	t.Helper()
	for _, rel := range files {
		writeSandboxFile(t, f, rel, "{}")
		retirementGit(t, f.clone, "add", rel)
	}
	retirementGit(t, f.clone, "commit", "-q", "-m", "manifests")
	pushWorkerBranch(t, f)
}

// Ignored build/cache output alone does not keep a dormant worker. Tier-A
// names inside third-party packages and compiled *.pyc files are not
// mistaken for planted secrets (v3).
func TestRetireDormantWorkerAllowsCacheOnlyIgnoredFiles(t *testing.T) {
	f := newDormantFixture(t)
	commitPushed(t, f, "package.json", "pyproject.toml")
	excludeInRepo(t, f, "node_modules/", ".venv/", "__pycache__/", "*.pyc", ".pytest_cache/", "coverage/")
	writeSandboxFile(t, f, "node_modules/pkg/index.js", "x")
	writeSandboxFile(t, f, "node_modules/@aws-sdk/credential-providers/index.js", "x")
	writeSandboxFile(t, f, ".venv/bin/python", "x")
	writeSandboxFile(t, f, ".venv/lib/site-packages/certifi/cacert.pem", "x")
	writeSandboxFile(t, f, "apps/api/__pycache__/m.cpython-315.pyc", "x")
	writeSandboxFile(t, f, "scripts/__pycache__/secret_scan.cpython-315.pyc", "x")
	writeSandboxFile(t, f, "tool.pyc", "x")
	writeSandboxFile(t, f, ".pytest_cache/v/cache", "x")
	writeSandboxFile(t, f, "coverage/lcov.info", "x")
	r, err := f.manager.RetireMerged("toast", false)
	assertDormantRetired(t, f, r, err)
	if r.IgnoredArchived != "" {
		t.Fatalf("cache output archived: %q", r.IgnoredArchived)
	}
}

// HEAD contained in another branch that ls-remote confirms live on origin.
func TestRetireDormantWorkerPreservedOnVerifiedOriginRef(t *testing.T) {
	f := newDormantFixture(t)
	head := commitUnlanded(t, f, "later")
	retirementGit(t, f.clone, "push", "-q", "origin", "HEAD:refs/heads/backup/toast")
	retirementGit(t, f.repo, "fetch", "-q", "origin")
	r, err := f.manager.RetireMerged("toast", true)
	if err != nil || r.Status != "eligible" || r.PreservedBy != "origin_ref" || r.RemoteBranch != "origin/backup/toast" || r.Head != head {
		t.Fatalf("verified origin ref: %+v %v", r, err)
	}
}

func TestRetireDormantWorkerRetainedUnlessEveryPreconditionHolds(t *testing.T) {
	cases := []struct {
		name, reason string
		change       func(*testing.T, *retirementFixture)
	}{
		{"unpushed commit", "dormant but unpreserved", func(t *testing.T, f *retirementFixture) {
			commitUnlanded(t, f, "local only")
		}},
		{"stale tracking ref only", "dormant but unpreserved", func(t *testing.T, f *retirementFixture) {
			commitUnlanded(t, f, "local only")
			retirementGit(t, f.clone, "update-ref", "refs/remotes/origin/"+fixtureBranch, "HEAD")
		}},
		{"dirty worktree", "dormant but dirty", func(t *testing.T, f *retirementFixture) {
			os.WriteFile(filepath.Join(f.clone, "scratch.txt"), []byte("untracked"), 0600)
		}},
		// Review item 1: runtime-path exclusions do not apply to dormant workers.
		{"untracked file under runtime-excluded dir", "dormant but dirty", func(t *testing.T, f *retirementFixture) {
			writeSandboxFile(t, f, "pkg/coverage/rules.py", "untracked source")
		}},
		{"untracked .claude file", "dormant but dirty", func(t *testing.T, f *retirementFixture) {
			writeSandboxFile(t, f, ".claude/notes.md", "untracked")
		}},
		{"edited tracked db", "dormant but dirty", func(t *testing.T, f *retirementFixture) {
			writeSandboxFile(t, f, "fixture.db", "v1")
			retirementGit(t, f.clone, "add", "fixture.db")
			retirementGit(t, f.clone, "commit", "-q", "-m", "fixture db")
			pushWorkerBranch(t, f)
			writeSandboxFile(t, f, "fixture.db", "v2")
		}},
		// Review item 2: ignored files outside the cache allowlist are never deleted.
		{"ignored checkpoint", "protected ignored file: .polecat-checkpoint.json", func(t *testing.T, f *retirementFixture) {
			excludeInRepo(t, f, ".polecat-checkpoint.json", "node_modules/")
			writeSandboxFile(t, f, ".polecat-checkpoint.json", "{}")
			writeSandboxFile(t, f, "node_modules/x.js", "x")
		}},
		{"ignored env", "protected ignored file: .env.local", func(t *testing.T, f *retirementFixture) {
			excludeInRepo(t, f, ".env*")
			writeSandboxFile(t, f, ".env.local", "SECRET=1")
		}},
		{"ignored tfvars", "protected ignored file: infra/prod.tfvars", func(t *testing.T, f *retirementFixture) {
			excludeInRepo(t, f, "*.tfvars")
			writeSandboxFile(t, f, "infra/prod.tfvars", "x")
		}},
		{"key inside an archivable dir", "protected ignored file: gen/deploy.pem", func(t *testing.T, f *retirementFixture) {
			excludeInRepo(t, f, "gen/")
			writeSandboxFile(t, f, "gen/client.py", "x")
			writeSandboxFile(t, f, "gen/deploy.pem", "x")
		}},
		// Tier C over the archive cap keeps the worker.
		{"archive over size cap", "ignored files too large to archive", func(t *testing.T, f *retirementFixture) {
			excludeInRepo(t, f, "gen/")
			writeSandboxFile(t, f, "gen/big.bin", "")
			if err := os.Truncate(filepath.Join(f.clone, "gen/big.bin"), dormantArchiveMaxBytes+1); err != nil {
				t.Fatal(err)
			}
		}},
		// A symlink out of the worktree is never archived or deleted unchecked.
		{"symlink out of the worktree", "symlink out of the worktree: gen/outside", func(t *testing.T, f *retirementFixture) {
			excludeInRepo(t, f, "gen/")
			writeSandboxFile(t, f, "gen/client.py", "x")
			if err := os.Symlink(t.TempDir(), filepath.Join(f.clone, "gen", "outside")); err != nil {
				t.Fatal(err)
			}
		}},
		{"ignored symlink out of the worktree", "symlink out of the worktree: outside", func(t *testing.T, f *retirementFixture) {
			excludeInRepo(t, f, "outside")
			if err := os.Symlink(t.TempDir(), filepath.Join(f.clone, "outside")); err != nil {
				t.Fatal(err)
			}
		}},
		// Review item 5: only a live origin branch proves preservation.
		{"ls-remote fails", "dormant preservation unverifiable", func(t *testing.T, f *retirementFixture) {
			retirementGit(t, f.repo, "remote", "set-url", "origin", filepath.Join(t.TempDir(), "missing.git"))
		}},
		// Review item 4: the structured hook_bead column counts too.
		{"structured hook column", "hook_bead column remains set: gt-task", func(t *testing.T, f *retirementFixture) {
			f.model["hookColumn"] = "gt-task"
		}},
		// Review item 6: stuck protects from cleanup.
		{"stuck", "agent_state=stuck", func(t *testing.T, f *retirementFixture) { f.fields.AgentState = "stuck" }},
		{"stash", "dormant but dirty", func(t *testing.T, f *retirementFixture) {
			os.WriteFile(filepath.Join(f.clone, "product.txt"), []byte("changed"), 0600)
			retirementGit(t, f.clone, "stash", "push")
		}},
		{"live session", "session_state=running", func(t *testing.T, f *retirementFixture) { f.model["session"] = true }},
		{"unknown session", "session_state=lookup_error", func(t *testing.T, f *retirementFixture) { f.model["sessionError"] = true }},
		{"recent session", "session active within", func(t *testing.T, f *retirementFixture) {
			name := session.PolecatSessionName(session.PrefixFor("testrig"), "toast")
			TouchSessionHeartbeat(f.manager.townRoot, name)
			data, _ := json.Marshal(SessionHeartbeat{Timestamp: dormantNow().Add(-10 * time.Minute), State: HeartbeatWorking})
			os.WriteFile(heartbeatFile(f.manager.townRoot, name), data, 0644)
		}},
		{"process in sandbox", "live_process_in_worktree", func(t *testing.T, f *retirementFixture) {
			f.model["openFile"] = filepath.Join(f.clone, "src")
		}},
		{"unknown processes", "worktree_activity=unknown", func(t *testing.T, f *retirementFixture) {
			f.model["openFileError"] = true
		}},
		{"hook still this worker's", "hook_bead=gt-task", func(t *testing.T, f *retirementFixture) {
			f.fields.HookBead = "gt-task"
			f.model["sourceStatus"] = "hooked"
			f.model["sourceAssignee"] = "testrig/polecats/toast"
		}},
		{"stuck with hook", "agent_state=stuck", func(t *testing.T, f *retirementFixture) {
			f.fields.AgentState = "stuck"
			f.fields.HookBead = "gt-task"
		}},
		{"assigned bead", "assigned work remains", func(t *testing.T, f *retirementFixture) {
			f.model["assigned"] = []any{map[string]any{"id": "gt-other", "status": "in_progress", "issue_type": "task"}}
		}},
		{"blocked active MR", "pending MR: gt-mr", func(t *testing.T, f *retirementFixture) { f.fields.ActiveMR = "gt-mr" }},
		{"push failed", "unfinished push or MR recovery", func(t *testing.T, f *retirementFixture) { f.fields.PushFailed = true }},
		{"recent activity", "dormant activity too recent", func(t *testing.T, f *retirementFixture) {
			f.model["updatedAt"] = dormantNow().Add(-time.Hour).UTC().Format(time.RFC3339)
		}},
		{"unknown activity", "dormant activity unknown", func(t *testing.T, f *retirementFixture) { f.model["updatedAt"] = "" }},
		{"spawning", "agent_state=spawning", func(t *testing.T, f *retirementFixture) { f.fields.AgentState = "spawning" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newDormantFixture(t)
			tc.change(t, f)
			f.save(t)
			r, err := f.manager.RetireMerged("toast", false)
			if err != nil || r.Status != "retained" || !strings.Contains(r.Reason, tc.reason) {
				t.Fatalf("want retained with %q, got %+v %v", tc.reason, r, err)
			}
			if _, err := os.Stat(f.clone); err != nil {
				t.Fatal("dormant worker removed")
			}
			if _, history := dormantModel(t, f); len(history) != 0 {
				t.Fatalf("retained worker's agent bead was written: %v", history)
			}
		})
	}
}

// thunderShape lays out what a real polecat worktree carries: gt-owned files
// with exactly gt's contents, caches, and a generated (ignored) source tree.
func thunderShape(t *testing.T, f *retirementFixture) {
	t.Helper()
	excludeInRepo(t, f, ".runtime/", "CLAUDE.md", "AGENTS.md", "gen_sdk/", ".import_linter_cache/",
		"*.egg-info/", ".next/", "node_modules/", "dist/")
	commitPushed(t, f, "package.json", "apps/web/package.json")
	writeSandboxFile(t, f, ".beads/redirect", "../../../.beads\n")
	writeSandboxFile(t, f, ".runtime/agent.lock", `{
  "pid": 38320,
  "acquired_at": "2026-12-12T01:44:00.36595+04:00",
  "session_id": "%17551",
  "hostname": "host.local"
}`)
	writeSandboxFile(t, f, ".runtime/agent.lock.flock", "")
	writeSandboxFile(t, f, ".runtime/session_id", "6fc9ab2e-2ccd-4c11-87a5-44aec2b1d4b3\n2026-12-12T01:44:00+04:00\n")
	writeSandboxFile(t, f, "CLAUDE.md", templates.RenderPolecatCLAUDEmd("testrig", "toast"))
	writeSandboxFile(t, f, "apps/api/gen_sdk/__init__.py", "")
	writeSandboxFile(t, f, "apps/api/gen_sdk/client.py", "generated client")
	writeSandboxFile(t, f, ".import_linter_cache/x.json", "{}")
	writeSandboxFile(t, f, ".codegraph/graph.db", "x")
	writeSandboxFile(t, f, "apps/api/pkg.egg-info/PKG-INFO", "x")
	writeSandboxFile(t, f, "apps/web/.next/build-manifest.json", "{}")
	writeSandboxFile(t, f, "apps/web/dist/app.js", "x")
	writeSandboxFile(t, f, "node_modules/pkg/index.js", "x")
}

// Tiers B and C: gt-owned files and caches are deleted, a generated tree is
// archived with its relative path, and the worker is retired.
func TestRetireDormantWorkerArchivesGeneratedIgnoredFiles(t *testing.T) {
	f := newDormantFixture(t)
	thunderShape(t, f)
	r, err := f.manager.RetireMerged("toast", true)
	if err != nil || r.Status != "eligible" || r.IgnoredArchived != "apps/api/gen_sdk" {
		t.Fatalf("dry run: %+v %v", r, err)
	}
	r, err = f.manager.RetireMerged("toast", false)
	assertDormantRetired(t, f, r, err)
	if data, err := os.ReadFile(filepath.Join(r.Archive, "ignored", "apps", "api", "gen_sdk", "client.py")); err != nil || string(data) != "generated client" {
		t.Fatalf("generated tree not archived: %q %v", data, err)
	}
	if r.IgnoredArchivedBytes != int64(len("generated client")) {
		t.Fatalf("archived bytes = %d", r.IgnoredArchivedBytes)
	}
	if _, err := os.Stat(filepath.Join(r.Archive, "ignored", ".runtime")); !os.IsNotExist(err) {
		t.Fatal("gt-owned runtime files were archived instead of discarded")
	}
}

// Tier C: an unexpected file in a gt-owned directory is archived, and a
// failed archive keeps the whole sandbox.
func TestRetireDormantWorkerArchivesUnexpectedRuntimeFile(t *testing.T) {
	t.Run("archived", func(t *testing.T) {
		f := newDormantFixture(t)
		thunderShape(t, f)
		writeSandboxFile(t, f, ".runtime/notes.txt", "keep me")
		r, err := f.manager.RetireMerged("toast", false)
		assertDormantRetired(t, f, r, err)
		if r.IgnoredArchived != ".runtime\napps/api/gen_sdk" {
			t.Fatalf("archived = %q", r.IgnoredArchived)
		}
		if data, err := os.ReadFile(filepath.Join(r.Archive, "ignored", ".runtime", "notes.txt")); err != nil || string(data) != "keep me" {
			t.Fatalf("unexpected runtime file not archived: %q %v", data, err)
		}
	})
	t.Run("archive fails", func(t *testing.T) {
		f := newDormantFixture(t)
		thunderShape(t, f)
		writeSandboxFile(t, f, ".runtime/notes.txt", "keep me")
		previous := retireCopyIgnored
		retireCopyIgnored = func(clone, dst string, paths []string) error {
			if err := os.MkdirAll(filepath.Join(dst, "partial"), 0700); err != nil {
				return err
			}
			return errors.New("synthetic copy failure")
		}
		t.Cleanup(func() { retireCopyIgnored = previous })
		r, err := f.manager.RetireMerged("toast", false)
		if err == nil || !strings.Contains(err.Error(), "sandbox retained") {
			t.Fatalf("failed archive did not keep the sandbox: %+v %v", r, err)
		}
		if data, err := os.ReadFile(filepath.Join(f.clone, ".runtime", "notes.txt")); err != nil || string(data) != "keep me" {
			t.Fatal("unarchived runtime file was deleted")
		}
		if _, err := os.Stat(filepath.Join(r.Archive, "ignored")); !os.IsNotExist(err) {
			t.Fatal("partial ignored-file copy left behind")
		}
	})
}

// v3 NB1 (A): a failed tier-C archive leaves the agent bead untouched, so
// the next `retire --all` takes the dormant route again (never the
// non-dormant route, which deletes ignored files unarchived), keeps the files
// while the copy keeps failing, and archives them once it succeeds.
func TestRetireDormantFailedArchiveThenRetireKeepsFiles(t *testing.T) {
	f := newDormantFixture(t)
	thunderShape(t, f)
	writeSandboxFile(t, f, ".runtime/notes.txt", "keep me")
	previous := retireCopyIgnored
	t.Cleanup(func() { retireCopyIgnored = previous })
	retireCopyIgnored = func(clone, dst string, paths []string) error { return errors.New("synthetic copy failure") }
	for pass := 1; pass <= 2; pass++ {
		r, err := f.manager.RetireMerged("toast", false)
		if err == nil || !strings.Contains(err.Error(), "sandbox retained") || !r.Dormant {
			t.Fatalf("pass %d: failed archive: %+v %v", pass, r, err)
		}
		if _, history := dormantModel(t, f); len(history) != 0 {
			t.Fatalf("pass %d: failed archive wrote the agent bead: %v", pass, history)
		}
		if data, err := os.ReadFile(filepath.Join(f.clone, ".runtime", "notes.txt")); err != nil || string(data) != "keep me" {
			t.Fatalf("pass %d: unarchived runtime file deleted", pass)
		}
	}
	retireCopyIgnored = previous
	r, err := f.manager.RetireMerged("toast", false)
	assertDormantRetired(t, f, r, err)
	if data, err := os.ReadFile(filepath.Join(r.Archive, "ignored", ".runtime", "notes.txt")); err != nil || string(data) != "keep me" {
		t.Fatalf("runtime file not archived on the successful run: %q %v", data, err)
	}
}

// v3 NB1 (B): reconcile --dormant archives tier C before it writes
// idle/clean, so the following non-dormant retirement deletes only files
// already archived. A failed archive writes nothing to the bead.
func TestReconcileDormantArchivesIgnoredBeforeIdleClean(t *testing.T) {
	t.Run("reconcile then retire", func(t *testing.T) {
		f := newDormantFixture(t)
		thunderShape(t, f)
		writeSandboxFile(t, f, ".runtime/notes.txt", "keep me")
		_, applied, reason, err := f.manager.ReconcileDormant("toast", false)
		_, saved, found := strings.Cut(reason, " ignored_archive=")
		if err != nil || !applied || !found {
			t.Fatalf("reconcile: %v %q %v", applied, reason, err)
		}
		check := func(when string) {
			t.Helper()
			for rel, want := range map[string]string{"apps/api/gen_sdk/client.py": "generated client", ".runtime/notes.txt": "keep me"} {
				if data, err := os.ReadFile(filepath.Join(saved, rel)); err != nil || string(data) != want {
					t.Fatalf("%s: %s not archived: %q %v", when, rel, data, err)
				}
			}
		}
		check("after reconcile")
		if data, err := os.ReadFile(filepath.Join(filepath.Dir(saved), "retirement.json")); err != nil || !strings.Contains(string(data), `"status": "reconciled"`) {
			t.Fatalf("reconcile archive evidence: %s %v", data, err)
		}
		description, _ := dormantModel(t, f)
		if fields := beads.ParseAgentFields(description); fields.AgentState != "idle" || fields.CleanupStatus != "clean" {
			t.Fatalf("agent bead = %q/%q, want idle/clean", fields.AgentState, fields.CleanupStatus)
		}
		// Second pass: idle/clean takes the non-dormant route.
		r, err := f.manager.RetireMerged("toast", false)
		if err != nil || r.Status != "retired" || r.Dormant {
			t.Fatalf("retire after reconcile: %+v %v", r, err)
		}
		if _, err := os.Stat(f.clone); !os.IsNotExist(err) {
			t.Fatal("sandbox not removed")
		}
		check("after retirement")
	})
	t.Run("archive fails", func(t *testing.T) {
		f := newDormantFixture(t)
		thunderShape(t, f)
		previous := retireCopyIgnored
		t.Cleanup(func() { retireCopyIgnored = previous })
		retireCopyIgnored = func(clone, dst string, paths []string) error { return errors.New("synthetic copy failure") }
		eligible, applied, _, err := f.manager.ReconcileDormant("toast", false)
		if err == nil || !eligible || applied {
			t.Fatalf("failed archive applied: %v %v %v", eligible, applied, err)
		}
		if _, history := dormantModel(t, f); len(history) != 0 {
			t.Fatalf("failed archive wrote the agent bead: %v", history)
		}
		retireCopyIgnored = previous
		r, err := f.manager.RetireMerged("toast", false)
		assertDormantRetired(t, f, r, err)
		if data, err := os.ReadFile(filepath.Join(r.Archive, "ignored", "apps", "api", "gen_sdk", "client.py")); err != nil || string(data) != "generated client" {
			t.Fatalf("generated tree not archived: %q %v", data, err)
		}
	})
}

// v3 NB2: a gt-owned name counts as disposable only with gt's own content;
// anything else is archived, never deleted.
func TestRetireDormantGtOwnedFilesNeedGtContent(t *testing.T) {
	for _, tc := range []struct{ name, rel, content, archived string }{
		{"redirect with notes", ".beads/redirect", "hand-written notes, not a redirect", ".beads"},
		{"claude notes", "CLAUDE.md", "agent's own scratch notes", "CLAUDE.md"},
		{"claude for another worker", "CLAUDE.md", templates.RenderPolecatCLAUDEmd("testrig", "other"), "CLAUDE.md"},
		{"agents notes", "AGENTS.md", "agent's own notes", "AGENTS.md"},
		{"session_id notes", ".runtime/session_id", "my notes\n", ".runtime"},
		{"agent.lock with extra field", ".runtime/agent.lock", `{"pid": 1, "notes": "x"}`, ".runtime"},
		{"non-empty flock", ".runtime/agent.lock.flock", "x", ".runtime"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDormantFixture(t)
			thunderShape(t, f)
			writeSandboxFile(t, f, tc.rel, tc.content)
			r, err := f.manager.RetireMerged("toast", false)
			assertDormantRetired(t, f, r, err)
			if !strings.Contains("\n"+r.IgnoredArchived+"\n", "\n"+tc.archived+"\n") {
				t.Fatalf("archived = %q, want %s", r.IgnoredArchived, tc.archived)
			}
			if data, err := os.ReadFile(filepath.Join(r.Archive, "ignored", tc.rel)); err != nil || string(data) != tc.content {
				t.Fatalf("%s not archived: %v", tc.rel, err)
			}
		})
	}
}

// v3 NB3: generic cache names count only beside a manifest, dependency dirs
// only beside theirs, root .delivery only at the root, and caches are walked
// for tier-A names. Unanchored dirs are archived; protected names retain.
func TestRetireDormantCacheDirsAnchoredAndWalked(t *testing.T) {
	for _, tc := range []struct {
		name               string
		exclude, manifests []string
		file               string
		reason, archived   string
	}{
		{"credentials in unanchored coverage", []string{"coverage/"}, nil, "pkg/coverage/credentials.json", "protected ignored file: pkg/coverage/credentials.json", ""},
		{"credentials in anchored coverage", []string{"coverage/"}, []string{"package.json"}, "coverage/credentials.json", "protected ignored file: coverage/credentials.json", ""},
		{"env file in a tool cache", []string{"__pycache__/"}, nil, "apps/__pycache__/.env", "protected ignored file: apps/__pycache__/.env", ""},
		{"key in dist beside package.json", []string{"dist/"}, []string{"apps/web/package.json"}, "apps/web/dist/deploy.key", "protected ignored file: apps/web/dist/deploy.key", ""},
		{"notes in unanchored coverage", []string{"coverage/"}, nil, "pkg/coverage/notes.md", "", "pkg/coverage"},
		{"unanchored node_modules", []string{"node_modules/"}, nil, "tools/node_modules/x.js", "", "tools/node_modules"},
		{"nested .delivery", nil, nil, "apps/.delivery/receipt.json", "", "apps/.delivery"},
		// v3.2 (review B1): dist/ and build/ are caches beside package.json
		// only; beside a Python manifest they are archived, as in v2.
		{"build beside pyproject", []string{"build/"}, []string{"pyproject.toml"}, "build/notes.md", "", "build"},
		{"dist beside setup.py", []string{"dist/"}, []string{"apps/api/setup.py"}, "apps/api/dist/x", "", "apps/api/dist"},
		// v3.2: the cache walk uses the same whole-token tier-A match.
		{"credentials in .mypy_cache", []string{".mypy_cache/"}, nil, ".mypy_cache/3.12/kasb_sdk/credentials.json", "protected ignored file: .mypy_cache/3.12/kasb_sdk/credentials.json", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDormantFixture(t)
			if len(tc.manifests) > 0 {
				commitPushed(t, f, tc.manifests...)
			}
			excludeInRepo(t, f, tc.exclude...)
			writeSandboxFile(t, f, tc.file, "payload")
			r, err := f.manager.RetireMerged("toast", false)
			if tc.reason != "" {
				if err != nil || r.Status != "retained" || !strings.Contains(r.Reason, tc.reason) {
					t.Fatalf("want retained with %q, got %+v %v", tc.reason, r, err)
				}
				if data, err := os.ReadFile(filepath.Join(f.clone, tc.file)); err != nil || string(data) != "payload" {
					t.Fatal("protected file deleted")
				}
				return
			}
			assertDormantRetired(t, f, r, err)
			if r.IgnoredArchived != tc.archived {
				t.Fatalf("archived = %q, want %q", r.IgnoredArchived, tc.archived)
			}
			if data, err := os.ReadFile(filepath.Join(r.Archive, "ignored", tc.file)); err != nil || string(data) != "payload" {
				t.Fatalf("%s not archived: %v", tc.file, err)
			}
		})
	}
}

// v3.1: protected words match whole tokens split on . _ - /, not substrings.
func TestDormantProtectedNameMatchesWholeTokens(t *testing.T) {
	for path, want := range map[string]bool{
		// Not protected: "secret" only inside a longer word.
		"apps/api/kasb_sdk/api/default/kasb_secretary_bundle_upload_complete_post.py": false,
		"apps/api/kasb_sdk/secretary.py":                                              false,
		"apps/api/kasb_sdk/kasb_secretary_upload/client.py":                           false,
		"Secretariat.md":                      false,
		"credentialing_notes.md":              false,
		"scripts/__pycache__/secret_scan.pyc": true, // token "secret"; caches exempt *.pyc separately
		// Protected, tokens and plurals.
		".secrets":                 true,
		"secrets.env":              true,
		"client_secret.json":       true,
		"foo.secret":               true,
		"config/Secrets/app.yaml":  true,
		"credentials.json":         true,
		"aws-credential-cache":     true,
		"terraform.tfstate":        true,
		"terraform.tfstate.backup": true,
		// Protected by the anchored name rules.
		".env":                     true,
		".env.local":               true,
		"deploy.pem":               true,
		"tls.key":                  true,
		"cert.p12":                 true,
		"id_rsa":                   true,
		"id_rsa.pub":               true,
		"infra/prod.tfvars":        true,
		".polecat-checkpoint.json": true,
		// Ordinary files.
		"apps/web/env.d.ts": false,
		"README.md":         false,
	} {
		if got := dormantProtectedName(strings.Split(path, "/")); got != want {
			t.Errorf("dormantProtectedName(%q) = %v, want %v", path, got, want)
		}
	}
}

// v3.2: build/ beside package.json stays disposable, and a .mypy_cache entry
// named after a kasb_secretary_* module is not a protected name.
func TestRetireDormantDisposableCachesAfterV32(t *testing.T) {
	f := newDormantFixture(t)
	commitPushed(t, f, "package.json", "pyproject.toml")
	excludeInRepo(t, f, "build/", ".mypy_cache/")
	writeSandboxFile(t, f, "build/app.js", "x")
	writeSandboxFile(t, f, ".mypy_cache/3.12/kasb_sdk/kasb_secretary_upload.data.json", "{}")
	writeSandboxFile(t, f, ".mypy_cache/3.12/kasb_sdk/kasb_secretary_upload.meta.json", "{}")
	r, err := f.manager.RetireMerged("toast", false)
	assertDormantRetired(t, f, r, err)
	if r.IgnoredArchived != "" {
		t.Fatalf("disposable caches archived: %q", r.IgnoredArchived)
	}
}

// v3.1 negative test: a generated SDK with "secretary" in its names is
// archived, not mistaken for a secret that keeps the worker.
func TestRetireDormantSecretaryNamesNotProtected(t *testing.T) {
	f := newDormantFixture(t)
	excludeInRepo(t, f, "kasb_sdk/")
	for _, rel := range []string{
		"apps/api/kasb_sdk/api/default/kasb_secretary_bundle_upload_complete_post.py",
		"apps/api/kasb_sdk/secretary.py",
		"apps/api/kasb_sdk/kasb_secretary_upload/client.py",
	} {
		writeSandboxFile(t, f, rel, "generated")
	}
	r, err := f.manager.RetireMerged("toast", false)
	assertDormantRetired(t, f, r, err)
	if r.IgnoredArchived != "apps/api/kasb_sdk" {
		t.Fatalf("archived = %q", r.IgnoredArchived)
	}
	if data, err := os.ReadFile(filepath.Join(r.Archive, "ignored", "apps/api/kasb_sdk/secretary.py")); err != nil || string(data) != "generated" {
		t.Fatalf("secretary.py not archived: %v", err)
	}
}

// Review item 3: lsof is found off PATH, and its absence keeps the worker.
func TestLsofBinaryFallsBackOffPath(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	previous := lsofFallback
	t.Cleanup(func() { lsofFallback = previous })
	stub := filepath.Join(t.TempDir(), "lsof")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	lsofFallback = stub
	if got, err := lsofBinary(); err != nil || got != stub {
		t.Fatalf("fallback not used: %q %v", got, err)
	}
	lsofFallback = filepath.Join(t.TempDir(), "missing")
	if _, err := lsofBinary(); err == nil {
		t.Fatal("missing lsof resolved")
	}
	if blocker := WorktreeActivityBlocker("", t.TempDir(), time.Now()); !strings.Contains(blocker, "worktree_activity=unknown") {
		t.Fatalf("missing lsof did not fail closed: %q", blocker)
	}
}

func TestRetireDormantWorkerLsofOffPath(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fallback bool
	}{{"fallback used", true}, {"neither found", false}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDormantFixture(t)
			town := filepath.Dir(f.modelFile)
			stubDir := t.TempDir()
			if err := os.Rename(filepath.Join(town, "bin", "lsof"), filepath.Join(stubDir, "lsof")); err != nil {
				t.Fatal(err)
			}
			dirs := []string{filepath.Join(town, "bin")}
			for _, tool := range []string{"git", "python3"} {
				p, err := exec.LookPath(tool)
				if err != nil {
					t.Skip(tool + " unavailable")
				}
				if _, err := os.Stat(filepath.Join(filepath.Dir(p), "lsof")); err == nil {
					t.Skip("lsof shares a directory with " + tool)
				}
				dirs = append(dirs, filepath.Dir(p))
			}
			t.Setenv("PATH", strings.Join(dirs, string(os.PathListSeparator)))
			previous := lsofFallback
			t.Cleanup(func() { lsofFallback = previous })
			lsofFallback = filepath.Join(stubDir, "missing")
			if tc.fallback {
				lsofFallback = filepath.Join(stubDir, "lsof")
			}
			r, err := f.manager.RetireMerged("toast", true)
			if tc.fallback && (err != nil || r.Status != "eligible") {
				t.Fatalf("fallback lsof not used: %+v %v", r, err)
			}
			if !tc.fallback && (err != nil || r.Status != "retained" || !strings.Contains(r.Reason, "worktree_activity=unknown")) {
				t.Fatalf("missing lsof did not keep the worker: %+v %v", r, err)
			}
		})
	}
}

// Review item 4: the compare-and-set covers structured columns, not only
// the description.
func TestMarkAgentIdleCleanDeclinesChangedStructuredField(t *testing.T) {
	f := newDormantFixture(t)
	id := f.manager.agentBeadID("toast")
	agent, _, err := f.manager.agentBeads().GetAgentBead(id)
	if err != nil || agent == nil {
		t.Fatalf("agent: %v %v", agent, err)
	}
	f.model["hookColumn"] = "gt-task"
	f.save(t)
	marked, err := f.manager.agentBeads().MarkAgentIdleCleanIfUnchanged(id, agent)
	if err != nil || marked {
		t.Fatalf("CAS ignored a structured hook change: %v %v", marked, err)
	}
	if _, history := dormantModel(t, f); len(history) != 0 {
		t.Fatal("declined CAS wrote the agent bead")
	}
	f.model["hookColumn"] = ""
	f.save(t)
	agent, _, _ = f.manager.agentBeads().GetAgentBead(id)
	if marked, err := f.manager.agentBeads().MarkAgentIdleCleanIfUnchanged(id, agent); err != nil || !marked {
		t.Fatalf("CAS on an unchanged record declined: %v %v", marked, err)
	}
}

// The max_idle_clean probe (ignoreSession) never uses the dormant route.
func TestInspectIdleCleanNeverTakesDormantRoute(t *testing.T) {
	for _, state := range []string{"working", "stuck"} {
		f := newDormantFixture(t)
		f.fields.AgentState = state
		f.save(t)
		r, _, err := f.manager.InspectIdleClean("toast")
		if err != nil || r.Status != "retained" || r.Dormant {
			t.Fatalf("%s: idle-cap probe took the dormant route: %+v %v", state, r, err)
		}
	}
}

func TestRetireDormantForeignBranchKeepsBranch(t *testing.T) {
	foreign := "polecat/other/gt-task+abc"
	checkoutForeign := func(t *testing.T, f *retirementFixture) {
		// Same-MR custody transfer: the source now belongs to the other worker.
		f.fields.AgentState = "done"
		f.fields.CleanupStatus = "clean"
		f.model["sourceStatus"] = "in_progress"
		f.model["sourceAssignee"] = "testrig/polecats/other"
		retirementGit(t, f.clone, "checkout", "-q", "-b", foreign)
		commitUnlanded(t, f, "transferred")
	}
	t.Run("preserved", func(t *testing.T) {
		f := newDormantFixture(t)
		checkoutForeign(t, f)
		retirementGit(t, f.clone, "push", "-q", "origin", "HEAD:refs/heads/"+foreign)
		head := retirementGit(t, f.clone, "rev-parse", "HEAD")
		f.save(t)
		r, err := f.manager.RetireMerged("toast", true)
		if err != nil || r.Status != "eligible" || !r.Dormant || !r.ForeignBranch || r.SourceDisposition != "reslung:testrig/polecats/other" {
			t.Fatalf("dry run: %+v %v", r, err)
		}
		r, err = f.manager.RetireMerged("toast", false)
		assertDormantRetired(t, f, r, err)
		if !r.ForeignBranch || r.SourceNote != "" {
			t.Fatalf("foreign retirement: %+v", r)
		}
		if got := retirementGit(t, f.repo, "rev-parse", "refs/heads/"+foreign); got != head {
			t.Fatalf("foreign branch moved or deleted: %s != %s", got, head)
		}
		bare := strings.TrimSpace(retirementGit(t, f.repo, "remote", "get-url", "origin"))
		if got := retirementGit(t, bare, "rev-parse", "refs/heads/"+foreign); got != head {
			t.Fatalf("foreign branch on origin moved or deleted: %s != %s", got, head)
		}
	})
	t.Run("unpreserved", func(t *testing.T) {
		f := newDormantFixture(t)
		checkoutForeign(t, f)
		f.save(t)
		r, err := f.manager.RetireMerged("toast", false)
		if err != nil || r.Status != "retained" || !strings.Contains(r.Reason, "branch does not belong to worker; dormant but unpreserved") {
			t.Fatalf("unpreserved foreign branch: %+v %v", r, err)
		}
		retirementGit(t, f.repo, "rev-parse", "refs/heads/"+foreign)
	})
	t.Run("open MR on foreign branch", func(t *testing.T) {
		f := newDormantFixture(t)
		checkoutForeign(t, f)
		retirementGit(t, f.clone, "push", "-q", "origin", "HEAD:refs/heads/"+foreign)
		f.model["mrs"] = []any{map[string]any{"id": "gt-mr", "status": "blocked", "labels": []any{"gt:merge-request"},
			"description": "branch: " + foreign + "\ntarget: main\nsource_issue: gt-task\n"}}
		f.save(t)
		r, err := f.manager.RetireMerged("toast", false)
		if err != nil || r.Status != "retained" || !strings.Contains(r.Reason, "gt-mr") {
			t.Fatalf("open foreign MR: %+v %v", r, err)
		}
		if _, err := os.Stat(f.clone); err != nil {
			t.Fatal("sandbox with an open MR removed")
		}
	})
}

func TestReconcileDormantSetsIdleCleanWithoutTerminalSource(t *testing.T) {
	f := newDormantFixture(t)
	eligible, applied, reason, err := f.manager.ReconcileDormant("toast", true)
	if err != nil || !eligible || applied || !strings.HasPrefix(reason, "dormant: ") {
		t.Fatalf("dry run: %v %v %q %v", eligible, applied, reason, err)
	}
	if _, history := dormantModel(t, f); len(history) != 0 {
		t.Fatal("dry run wrote the agent bead")
	}
	eligible, applied, _, err = f.manager.ReconcileDormant("toast", false)
	if err != nil || !eligible || !applied {
		t.Fatalf("apply: %v %v %v", eligible, applied, err)
	}
	description, _ := dormantModel(t, f)
	fields := beads.ParseAgentFields(description)
	if fields.AgentState != "idle" || fields.CleanupStatus != "clean" {
		t.Fatalf("agent bead = %q/%q, want idle/clean", fields.AgentState, fields.CleanupStatus)
	}
	if _, err := os.Stat(f.clone); err != nil {
		t.Fatal("reconcile removed the sandbox")
	}
}

func TestReconcileDormantRefusesUnsafeWorkers(t *testing.T) {
	for name, tc := range map[string]struct {
		reason string
		change func(*testing.T, *retirementFixture)
	}{
		"unpreserved": {"dormant but unpreserved", func(t *testing.T, f *retirementFixture) { commitUnlanded(t, f, "local only") }},
		"process":     {"live_process_in_worktree", func(t *testing.T, f *retirementFixture) { f.model["openFile"] = f.clone }},
		"hook":        {"hook remains set", func(t *testing.T, f *retirementFixture) { f.fields.HookBead = "gt-task" }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newDormantFixture(t)
			tc.change(t, f)
			f.save(t)
			eligible, applied, reason, err := f.manager.ReconcileDormant("toast", false)
			if err != nil || eligible || applied || !strings.Contains(reason, tc.reason) {
				t.Fatalf("want refusal %q: %v %v %q %v", tc.reason, eligible, applied, reason, err)
			}
			if _, history := dormantModel(t, f); len(history) != 0 {
				t.Fatal("refused reconcile wrote the agent bead")
			}
		})
	}
}
