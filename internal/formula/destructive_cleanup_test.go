package formula

import (
	"regexp"
	"strings"
	"testing"
)

// Operator ban since 2026-08-26: `bd mol wisp gc`, a mutating `gt reaper`
// command and `gt compact` deleted real beads, and on 2026-12-03 a witness
// following the embedded patrol fallback deleted 4891 kasb wisps including two
// live merge requests. No embedded formula may instruct an agent to run them.
// Read-only forms stay allowed: `gt reaper databases|scan`, `gt compact --dry-run`.
var destructiveCleanupLine = regexp.MustCompile(
	`\bbd\s+mol\s+wisp\s+gc\b|\bgt\s+reaper\s+(?:reap|purge|auto-close)\b|\bgt\s+compact\b`)

// A line that forbids or reports the command is policy text, not an instruction.
var negatedLine = regexp.MustCompile(`(?i)\b(?:never|not|don't|banned|ban|suspended|skipped|refuse[sd]?)\b`)

func destructiveCleanupLines(text string) []string {
	var found []string
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if !destructiveCleanupLine.MatchString(line) || negatedLine.MatchString(line) {
			continue
		}
		if dryRunCompactOnly(line) {
			continue
		}
		found = append(found, line)
	}
	return found
}

// dryRunCompactOnly: every `gt compact` on the line is a --dry-run preview and
// nothing else destructive appears.
func dryRunCompactOnly(line string) bool {
	if regexp.MustCompile(`\bbd\s+mol\s+wisp\s+gc\b|\bgt\s+reaper\s+(?:reap|purge|auto-close)\b`).MatchString(line) {
		return false
	}
	for _, part := range regexp.MustCompile(`[;&|]+`).Split(line, -1) {
		part = strings.TrimSpace(strings.Trim(part, "`"))
		if regexp.MustCompile(`\bgt\s+compact\b`).MatchString(part) &&
			(!strings.Contains(part, "--dry-run") || strings.Contains(part, "report")) {
			return false
		}
	}
	return true
}

func TestEmbeddedFormulasNeverRunDestructiveCleanup(t *testing.T) {
	entries, err := formulasFS.ReadDir("formulas")
	if err != nil {
		t.Fatalf("read embedded formulas: %v", err)
	}
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".formula.toml") {
			continue
		}
		data, err := formulasFS.ReadFile("formulas/" + name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		// Raw text catches multi-line strings; the parsed form decodes \n escapes
		// in single-line descriptions (the witness patrol's first step).
		texts := []string{string(data)}
		if f, err := Parse(data); err == nil {
			texts = append(texts, f.Description)
			for _, step := range f.Steps {
				texts = append(texts, step.Description)
			}
		}
		for _, text := range texts {
			if lines := destructiveCleanupLines(text); len(lines) > 0 {
				t.Errorf("%s instructs a banned cleanup command: %q", name, lines)
			}
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("no embedded formulas were checked")
	}
}

func TestDestructiveCleanupLinesMatcher(t *testing.T) {
	banned := []string{
		"bd mol wisp gc --closed --force",
		"  bd mol wisp gc --age 1h --force",
		"$ bd mol wisp gc",
		"gt reaper reap --db=<name> \\",
		"gt reaper purge --db=x",
		"gt reaper auto-close --db=x",
		"gt compact --verbose",
		"gt compact report",
		"gt compact report --weekly",
		"gt compact",
		"`bd mol wisp gc --closed --force`",
		"- bd mol wisp gc",
		"cd rig && bd mol wisp gc --force",
		"First, run `bd mol wisp gc --closed --force` to clean up.",
		"bd  mol wisp gc",
		"gt compact --dry-run; gt compact",
	}
	for _, line := range banned {
		if len(destructiveCleanupLines(line)) != 1 {
			t.Errorf("should be banned: %q", line)
		}
	}
	allowed := []string{
		"gt compact --dry-run --json",
		"gt reaper scan --db=<name> --port=3307 \\",
		"gt reaper databases --json",
		"Never run `bd mol wisp gc`, `gt reaper`, or `gt compact` directly.",
		"# SUSPENDED by operator 2026-08-26: wisp gc / reaper deleted 43 real beads",
		"Do not run `gt compact report` — it runs compaction.",
		"`gt compact --dry-run --json`",
	}
	for _, line := range allowed {
		if got := destructiveCleanupLines(line); len(got) != 0 {
			t.Errorf("should be allowed: %q (matched %q)", line, got)
		}
	}
}
