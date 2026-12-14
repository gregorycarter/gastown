package daemon

import (
	"context"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDaemonRunsBoundedPolecatRetirementInTown(t *testing.T) {
	town := t.TempDir()
	bin := filepath.Join(town, "bin")
	if err := os.MkdirAll(bin, 0755); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\npwd > retirement-cwd\nprintf '%s\\n' \"$@\" > retirement-args\nprintf '[]\\n'\n"
	if err := os.WriteFile(filepath.Join(bin, "gt"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	d := &Daemon{ctx: context.Background(), config: &Config{TownRoot: town}, logger: log.New(io.Discard, "", 0)}
	d.retireMergedPolecats()
	data, err := os.ReadFile(filepath.Join(town, "retirement-args"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "polecat\nretire\n--all\n--limit\n2\n--json\n" {
		t.Fatalf("unbounded or wrong cleanup: %s", data)
	}
	cwd, err := os.ReadFile(filepath.Join(town, "retirement-cwd"))
	if err != nil {
		t.Fatal(err)
	}
	actual, err := filepath.EvalSymlinks(strings.TrimSpace(string(cwd)))
	if err != nil {
		t.Fatal(err)
	}
	expected, _ := filepath.EvalSymlinks(town)
	if actual != expected {
		t.Fatalf("wrong authority: %s", cwd)
	}
}

// hq-1mlu9y: an idle sweep waits polecatRetireInterval; a productive one reruns next heartbeat.
func TestDaemonRetirementCadence(t *testing.T) {
	town := t.TempDir()
	bin := filepath.Join(town, "bin")
	if err := os.MkdirAll(bin, 0755); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(town, "out.json")
	script := "#!/bin/sh\necho x >> " + filepath.Join(town, "calls") + "\ncat " + out + "\n"
	if err := os.WriteFile(filepath.Join(bin, "gt"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	clock := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC)
	old := retireNow
	retireNow = func() time.Time { return clock }
	t.Cleanup(func() { retireNow = old })
	calls := func() int {
		data, _ := os.ReadFile(filepath.Join(town, "calls"))
		return strings.Count(string(data), "x")
	}
	d := &Daemon{ctx: context.Background(), config: &Config{TownRoot: town}, logger: log.New(io.Discard, "", 0)}

	_ = os.WriteFile(out, []byte(`[{"status":"retained"}]`), 0644)
	d.retireMergedPolecats()
	clock = clock.Add(7 * time.Minute) // next heartbeat: idle sweep is not due
	d.retireMergedPolecats()
	if calls() != 1 {
		t.Fatalf("idle sweep reran before the interval: %d calls", calls())
	}
	clock = clock.Add(polecatRetireInterval)
	_ = os.WriteFile(out, []byte(`[{"status":"retired"},{"status":"retained"}]`), 0644)
	d.retireMergedPolecats()
	clock = clock.Add(7 * time.Minute) // productive sweep: run again at once
	d.retireMergedPolecats()
	if calls() != 3 {
		t.Fatalf("productive sweep did not rerun next heartbeat: %d calls", calls())
	}
}
