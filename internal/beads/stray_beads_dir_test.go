package beads

import (
	"os"
	"path/filepath"
	"testing"
)

func mkdirAll(t *testing.T, parts ...string) string {
	t.Helper()
	p := filepath.Join(parts...)
	if err := os.MkdirAll(p, 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// hq-dysrcl: a stray mayor/rig/.beads (audit.log + locks only) must not
// capture the rig; resolution falls through to the ancestor database as bd -C
// does. Other shapes keep their previous resolution.
func TestResolveBeadsDirIgnoresStrayAuditLocksDir(t *testing.T) {
	root := t.TempDir()
	rigDB := mkdirAll(t, root, ".beads")
	writeFile(t, filepath.Join(rigDB, "config.yaml"), "prefix: kasb\n")
	work := mkdirAll(t, root, "mayor", "rig")

	// An empty local .beads (bd init in progress) is not stray.
	empty := mkdirAll(t, root, "initing")
	mkdirAll(t, empty, ".beads")
	if got := ResolveBeadsDir(empty); got != filepath.Join(empty, ".beads") {
		t.Fatalf("empty .beads: got %s, want local", got)
	}

	// No local .beads at all: unchanged (the would-be local path).
	if got := ResolveBeadsDir(work); got != filepath.Join(work, ".beads") {
		t.Fatalf("absent local .beads: got %s, want the local path (unchanged behaviour)", got)
	}

	// The stray shape the burn step created.
	stray := mkdirAll(t, work, ".beads", "locks")
	writeFile(t, filepath.Join(stray, "..", "audit.log"), "{}\n")
	if got := ResolveBeadsDir(work); got != rigDB {
		t.Fatalf("stray .beads: got %s, want the ancestor database %s", got, rigDB)
	}

	// A formulas-only project .beads stays local.
	proj := mkdirAll(t, root, "checkout")
	mkdirAll(t, proj, ".beads", "formulas")
	if got := ResolveBeadsDir(proj); got != filepath.Join(proj, ".beads") {
		t.Fatalf("formulas-only .beads: got %s, want local", got)
	}

	// A real local database stays local even beside an ancestor database.
	local := mkdirAll(t, root, "other")
	localDB := mkdirAll(t, local, ".beads")
	writeFile(t, filepath.Join(localDB, "metadata.json"), "{}")
	mkdirAll(t, localDB, "locks")
	if got := ResolveBeadsDir(local); got != localDB {
		t.Fatalf("real local db: got %s, want %s", got, localDB)
	}
}

// hq-dysrcl: gt's own writers (bead locks, the detach audit log) write beside
// an existing database and never create a .beads directory.
func TestBeadsWritersNeverCreateBeadsDir(t *testing.T) {
	root := t.TempDir()
	rigDB := mkdirAll(t, root, ".beads")
	writeFile(t, filepath.Join(rigDB, "config.yaml"), "prefix: kasb\n")
	work := mkdirAll(t, root, "mayor", "rig")

	b := New(work)
	unlock, err := b.lockBead("kasb-rp2u5")
	if err != nil {
		t.Fatalf("lockBead: %v", err)
	}
	unlock()
	if err := b.LogDetachAudit(DetachAuditEntry{}); err != nil {
		t.Fatalf("LogDetachAudit: %v", err)
	}
	if _, err := os.Stat(filepath.Join(work, ".beads")); !os.IsNotExist(err) {
		t.Fatalf("a .beads was created under %s (err=%v)", work, err)
	}
	for _, p := range []string{filepath.Join(rigDB, "locks", "kasb-rp2u5.flock"), filepath.Join(rigDB, "audit.log")} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected %s: %v", p, err)
		}
	}

	// No database anywhere: an error, and still nothing created.
	bare := t.TempDir()
	nb := New(bare)
	if _, err := nb.lockBead("x"); err == nil {
		t.Fatal("lockBead with no database must fail")
	}
	if err := nb.LogDetachAudit(DetachAuditEntry{}); err == nil {
		t.Fatal("LogDetachAudit with no database must fail")
	}
	if _, err := os.Stat(filepath.Join(bare, ".beads")); !os.IsNotExist(err) {
		t.Fatalf("a .beads was created under %s (err=%v)", bare, err)
	}
}
