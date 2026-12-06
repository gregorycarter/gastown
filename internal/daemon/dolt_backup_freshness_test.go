package daemon

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func backupFreshnessFixture(t *testing.T, live []string, backups map[string]time.Duration) (*DoltServerManager, string) {
	t.Helper()
	town := t.TempDir()
	dataDir := filepath.Join(town, ".dolt-data")
	for _, db := range live {
		if err := os.MkdirAll(filepath.Join(dataDir, db), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	for db, age := range backups {
		dir := filepath.Join(town, ".dolt-backup", db)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		old := now.Add(-age)
		if err := os.Chtimes(dir, old, old); err != nil {
			t.Fatal(err)
		}
	}
	m := &DoltServerManager{townRoot: town, config: &DoltServerConfig{DataDir: dataDir}}
	return m, town
}

func warnedFor(warnings []string, db string) bool {
	for _, w := range warnings {
		if strings.Contains(w, "\""+db+"\"") {
			return true
		}
	}
	return false
}

func TestBackupFreshnessUsesRecordedLastSuccess(t *testing.T) {
	m, town := backupFreshnessFixture(t, []string{"idle", "busy"}, map[string]time.Duration{
		"idle": 35 * time.Hour, // no new commits: sync succeeds but writes nothing
		"busy": 10 * time.Minute,
	})
	state := map[string]doltBackupState{
		"idle": {LastSuccess: time.Now().Add(-5 * time.Minute), LastAttempt: time.Now().Add(-5 * time.Minute)},
	}
	if err := writeDoltBackupState(filepath.Join(town, ".runtime", "dolt-backup-state.json"), state); err != nil {
		t.Fatal(err)
	}
	if w := m.checkBackupFreshness(); len(w) != 0 {
		t.Fatalf("expected no warnings, got %v", w)
	}
}

func TestBackupFreshnessWarnsWhenSyncsStopped(t *testing.T) {
	m, town := backupFreshnessFixture(t, []string{"stuck"}, map[string]time.Duration{"stuck": 5 * time.Hour})
	state := map[string]doltBackupState{
		"stuck": {Failures: 3, LastSuccess: time.Now().Add(-5 * time.Hour), LastAttempt: time.Now(), Error: "boom"},
	}
	if err := writeDoltBackupState(filepath.Join(town, ".runtime", "dolt-backup-state.json"), state); err != nil {
		t.Fatal(err)
	}
	if w := m.checkBackupFreshness(); !warnedFor(w, "stuck") {
		t.Fatalf("expected a stale warning for stuck, got %v", w)
	}
}

func TestBackupFreshnessFallsBackToMtimeWithoutState(t *testing.T) {
	m, _ := backupFreshnessFixture(t, []string{"old", "new"}, map[string]time.Duration{
		"old": 3 * time.Hour,
		"new": time.Minute,
	})
	w := m.checkBackupFreshness()
	if !warnedFor(w, "old") || warnedFor(w, "new") || len(w) != 1 {
		t.Fatalf("expected one warning for old, got %v", w)
	}
}

func TestBackupFreshnessSkipsRemovedDatabases(t *testing.T) {
	m, _ := backupFreshnessFixture(t, []string{"kept"}, map[string]time.Duration{
		"kept":    3 * time.Hour,
		"removed": 700 * time.Hour, // rig removed from the server; backup kept as an archive
	})
	w := m.checkBackupFreshness()
	if warnedFor(w, "removed") {
		t.Fatalf("removed database must not warn: %v", w)
	}
	if !warnedFor(w, "kept") {
		t.Fatalf("live stale database must still warn: %v", w)
	}
}

func TestBackupFreshnessChecksAllWhenDataDirUnreadable(t *testing.T) {
	m, _ := backupFreshnessFixture(t, nil, map[string]time.Duration{"orphan": 3 * time.Hour})
	m.config.DataDir = filepath.Join(m.townRoot, "missing")
	if w := m.checkBackupFreshness(); !warnedFor(w, "orphan") {
		t.Fatalf("unreadable data dir should fall back to checking every backup, got %v", w)
	}
}

func TestBackupFreshnessEmptyDataDirChecksAll(t *testing.T) {
	m, _ := backupFreshnessFixture(t, nil, map[string]time.Duration{"db": 3 * time.Hour})
	if err := os.MkdirAll(m.config.DataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if w := m.checkBackupFreshness(); !warnedFor(w, "db") {
		t.Fatalf("empty data dir should fall back to checking every backup, got %v", w)
	}
}

func TestBackupFreshnessVanishedDatabaseStillAttemptedWarns(t *testing.T) {
	m, town := backupFreshnessFixture(t, []string{"other"}, map[string]time.Duration{"gone": 3 * time.Hour})
	state := map[string]doltBackupState{
		"gone": {Failures: 2, LastSuccess: time.Now().Add(-3 * time.Hour), LastAttempt: time.Now().Add(-time.Minute), Error: "no such dir"},
	}
	if err := writeDoltBackupState(filepath.Join(town, ".runtime", "dolt-backup-state.json"), state); err != nil {
		t.Fatal(err)
	}
	if w := m.checkBackupFreshness(); !warnedFor(w, "gone") {
		t.Fatalf("a database the patrol still syncs must warn even if missing from the data dir, got %v", w)
	}
}

func TestBackupFreshnessCorruptStateFallsBackToMtime(t *testing.T) {
	m, town := backupFreshnessFixture(t, []string{"db"}, map[string]time.Duration{"db": 3 * time.Hour})
	f := filepath.Join(town, ".runtime", "dolt-backup-state.json")
	if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f, []byte("{\"db\": {\"lastSu"), 0o644); err != nil {
		t.Fatal(err)
	}
	var logged []string
	m.logger = func(format string, v ...interface{}) { logged = append(logged, format) }
	if w := m.checkBackupFreshness(); !warnedFor(w, "db") {
		t.Fatalf("corrupt state should fall back to mtime and warn, got %v", w)
	}
	if len(logged) == 0 {
		t.Fatal("expected the state read error to be logged")
	}
}

func TestBackupFreshnessNonUTCOffsetAndNewerMtime(t *testing.T) {
	m, town := backupFreshnessFixture(t, []string{"a", "b"}, map[string]time.Duration{
		"a": 5 * time.Hour,
		"b": time.Minute, // mtime newer than a stale LastSuccess
	})
	zone := time.FixedZone("X", -7*3600)
	state := map[string]doltBackupState{
		"a": {LastSuccess: time.Now().Add(-10 * time.Minute).In(zone), LastAttempt: time.Now().In(zone)},
		"b": {LastSuccess: time.Now().Add(-9 * time.Hour), LastAttempt: time.Now()},
	}
	if err := writeDoltBackupState(filepath.Join(town, ".runtime", "dolt-backup-state.json"), state); err != nil {
		t.Fatal(err)
	}
	if w := m.checkBackupFreshness(); len(w) != 0 {
		t.Fatalf("expected no warnings, got %v", w)
	}
}
