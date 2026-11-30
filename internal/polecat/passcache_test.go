package polecat

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/steveyegge/gastown/internal/git"
)

func TestMRDescriptionBranch(t *testing.T) {
	cases := []struct {
		desc string
		want string
		ok   bool
	}{
		{"branch: polecat/a/kasb-1+x\ntarget: main\n", "polecat/a/kasb-1+x", true},
		{"branch: polecat/a\n", "polecat/a", true},
		{"branch: polecat/a", "", false}, // live lookup needs the newline too
		{"target: main\nbranch: polecat/a\n", "", false},
		{"branch: \n", "", false},
		{"", "", false},
	}
	for _, c := range cases {
		got, ok := mrDescriptionBranch(c.desc)
		if got != c.want || ok != c.ok {
			t.Errorf("mrDescriptionBranch(%q) = %q,%v want %q,%v", c.desc, got, ok, c.want, c.ok)
		}
	}
}

func TestCachedListLoadsOncePerPassAndReloadsInvalidated(t *testing.T) {
	end := BeginPass()
	defer end()
	r := currentPass().rig("/rig")
	var loads atomic.Int32
	load := func(name string) (*Polecat, error) {
		loads.Add(1)
		return &Polecat{Name: name, State: StateIdle}, nil
	}

	got := r.cachedList([]string{"a", "b"}, load)
	if len(got) != 2 || loads.Load() != 2 {
		t.Fatalf("first list: %d entries, %d loads", len(got), loads.Load())
	}
	got[0].State = StateWorking // callers get copies
	again := r.cachedList([]string{"a", "b"}, load)
	if loads.Load() != 2 {
		t.Fatalf("second list reloaded: %d loads", loads.Load())
	}
	if again[0].State != StateIdle {
		t.Fatalf("a caller mutation leaked into the cache")
	}

	InvalidatePassPolecat("/rig", "a")
	_ = r.cachedList([]string{"a", "b"}, load)
	if loads.Load() != 3 {
		t.Fatalf("invalidated polecat not reloaded: %d loads", loads.Load())
	}

	// A removed directory drops its entry; re-created later, it loads fresh.
	_ = r.cachedList([]string{"b"}, load)
	_ = r.cachedList([]string{"a", "b"}, load)
	if loads.Load() != 4 {
		t.Fatalf("re-created polecat served from a stale entry: %d loads", loads.Load())
	}
}

func TestInvalidatePassDropsEverything(t *testing.T) {
	end := BeginPass()
	defer end()
	r := currentPass().rig("/rig")
	var loads atomic.Int32
	load := func(name string) (*Polecat, error) { loads.Add(1); return &Polecat{Name: name}, nil }
	_ = r.cachedList([]string{"a"}, load)
	s := &screenCache{rig: r}
	s.storeVerdict("a", StateIdle, screenResult{reusable: true})

	InvalidatePass()
	r2 := currentPass().rig("/rig")
	_ = r2.cachedList([]string{"a"}, load)
	if loads.Load() != 2 {
		t.Fatalf("InvalidatePass kept the list: %d loads", loads.Load())
	}
	if _, ok := (&screenCache{rig: r2}).verdict("a", StateIdle); ok {
		t.Fatal("InvalidatePass kept a verdict")
	}
}

func TestInvalidatePassPolecatDropsItsVerdictsOnly(t *testing.T) {
	end := BeginPass()
	defer end()
	s := &screenCache{rig: currentPass().rig("/rig")}
	s.storeVerdict("a", StateIdle, screenResult{reusable: true})
	s.storeVerdict("a", StateDone, screenResult{reusable: false})
	s.storeVerdict("ab", StateIdle, screenResult{reusable: true})
	InvalidatePassPolecatAllRigs("a")
	if _, ok := s.verdict("a", StateIdle); ok {
		t.Fatal("verdict for a/idle survived")
	}
	if _, ok := s.verdict("a", StateDone); ok {
		t.Fatal("verdict for a/done survived")
	}
	if _, ok := s.verdict("ab", StateIdle); !ok {
		t.Fatal("verdict for another polecat was dropped")
	}
}

func TestBeginPassDoesNotNestAndEnds(t *testing.T) {
	end := BeginPass()
	inner := BeginPass()
	inner()
	if currentPass() == nil {
		t.Fatal("inner end ended the outer pass")
	}
	end()
	if currentPass() != nil {
		t.Fatal("pass still active after end")
	}
	// Outside a pass the invalidators are no-ops.
	InvalidatePass()
	InvalidatePassPolecatAllRigs("a")
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// The remote-tip snapshot answers polecat branches (present and absent) from
// one ls-remote, and leaves other branches to a live query.
func TestRemoteTipLookupSnapshot(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	work := filepath.Join(root, "work")
	runGit(t, root, "init", "-q", "--bare", remote)
	runGit(t, root, "init", "-q", work)
	runGit(t, work, "commit", "-q", "--allow-empty", "-m", "one")
	runGit(t, work, "remote", "add", "origin", remote)
	runGit(t, work, "push", "-q", "origin", "HEAD:refs/heads/polecat/a/kasb-1")
	sha := runGit(t, work, "rev-parse", "HEAD")

	s := &screenCache{rig: newRigPassCache()}
	g := git.NewGit(work)
	lookup := s.remoteTipLookup(g)

	if got, ok := lookup("origin", "polecat/a/kasb-1"); !ok || got != sha {
		t.Fatalf("present branch: %q,%v want %q,true", got, ok, sha)
	}
	if got, ok := lookup("origin", "polecat/b/kasb-2"); !ok || got != "" {
		t.Fatalf("absent branch: %q,%v want \"\",true", got, ok)
	}
	if _, ok := lookup("origin", "main"); ok {
		t.Fatal("non-polecat branch must fall back to a live query")
	}

	// The snapshot is taken once: a later push is not seen in this pass.
	runGit(t, work, "commit", "-q", "--allow-empty", "-m", "two")
	runGit(t, work, "push", "-q", "origin", "HEAD:refs/heads/polecat/b/kasb-2")
	if got, ok := lookup("origin", "polecat/b/kasb-2"); !ok || got != "" {
		t.Fatalf("snapshot re-read the remote: %q,%v", got, ok)
	}

	// Wired into git.Git, RemoteBranchTip reads the snapshot; the plain Git
	// still reads live.
	screened := g.WithRemoteTipLookup(lookup)
	if tip, err := screened.RemoteBranchTip("origin", "polecat/b/kasb-2"); err != nil || tip != "" {
		t.Fatalf("screened tip: %q,%v", tip, err)
	}
	live, err := g.RemoteBranchTip("origin", "polecat/b/kasb-2")
	if err != nil || live == "" {
		t.Fatalf("live tip: %q,%v", live, err)
	}

	// A failed snapshot (unknown remote) falls back to live queries.
	bad := (&screenCache{rig: newRigPassCache()}).remoteTipLookup(g)
	if _, ok := bad("no-such-remote", "polecat/a/kasb-1"); ok {
		t.Fatal("failed snapshot answered")
	}
}

// A polecat the live reuse gate refused stays out of the screen for the rest
// of the pass, whatever its cached verdict said.
func TestMarkPassReuseRefusedOverridesVerdict(t *testing.T) {
	end := BeginPass()
	defer end()
	s := &screenCache{rig: currentPass().rig("/rig")}
	s.storeVerdict("a", StateIdle, screenResult{reusable: true})
	MarkPassReuseRefused("/rig", "a")
	v, ok := s.verdict("a", StateIdle)
	if !ok || v.reusable {
		t.Fatalf("refused polecat screened as %+v,%v; want not reusable", v, ok)
	}
	s.storeVerdict("a", StateDone, screenResult{reusable: true})
	if v, _ := s.verdict("a", StateDone); v.reusable {
		t.Fatal("refusal must hold for every state in the pass")
	}
	end()
	end2 := BeginPass()
	defer end2()
	s2 := &screenCache{rig: currentPass().rig("/rig")}
	if _, ok := s2.verdict("a", StateIdle); ok {
		t.Fatal("refusal leaked into the next pass")
	}
}
