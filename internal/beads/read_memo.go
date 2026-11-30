package beads

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// kasb-fxi7k: one scheduler pass listed the open sling contexts of every
// database three or four times before its first dispatch (feed, stale-context
// cleanup, assessment), about 13 identical bd queries. The read memo lets a
// pass reuse such a listing until anything in this process writes to beads.
//
// Rules:
//   - The memo is off unless a caller (the scheduler dispatch) turns it on.
//   - Every bd invocation through Beads.run that is not known read-only bumps
//     the write generation before and after it runs; an entry is served only
//     while the generation is unchanged since its read started.
//   - Writes by other processes are not seen until the next write here or the
//     end of the pass, the same staleness a pass already had between reading
//     the queue and dispatching from it.

var (
	bdWriteGeneration atomic.Uint64

	readMemoMu      sync.Mutex
	readMemoActive  bool
	readMemoEntries map[string]readMemoEntry
)

type readMemoEntry struct {
	generation uint64
	issues     []*Issue
}

// BeginReadMemo turns the read memo on for this process; the returned func
// turns it off and drops all entries. Calls do not nest.
func BeginReadMemo() (end func()) {
	readMemoMu.Lock()
	defer readMemoMu.Unlock()
	if readMemoActive {
		return func() {}
	}
	readMemoActive = true
	readMemoEntries = make(map[string]readMemoEntry)
	return func() {
		readMemoMu.Lock()
		defer readMemoMu.Unlock()
		readMemoActive = false
		readMemoEntries = nil
	}
}

// ReadMemoActive reports whether the read memo is on.
func ReadMemoActive() bool {
	readMemoMu.Lock()
	defer readMemoMu.Unlock()
	return readMemoActive
}

// InvalidateReadMemo drops every memoised read (for writes made outside
// Beads.run, such as a sling running bd in a subprocess).
func InvalidateReadMemo() { bdWriteGeneration.Add(1) }

// memoisedIssues returns a memoised listing for key, or runs load and keeps
// its result while no write happens.
func memoisedIssues(key string, load func() ([]*Issue, error)) ([]*Issue, error) {
	readMemoMu.Lock()
	active := readMemoActive
	if active {
		if e, ok := readMemoEntries[key]; ok && e.generation == bdWriteGeneration.Load() {
			readMemoMu.Unlock()
			return copyIssues(e.issues), nil
		}
	}
	readMemoMu.Unlock()
	if !active {
		return load()
	}

	gen := bdWriteGeneration.Load()
	issues, err := load()
	if err != nil {
		return issues, err
	}
	readMemoMu.Lock()
	if readMemoActive && gen == bdWriteGeneration.Load() {
		readMemoEntries[key] = readMemoEntry{generation: gen, issues: copyIssues(issues)}
	}
	readMemoMu.Unlock()
	return issues, nil
}

func copyIssues(in []*Issue) []*Issue {
	if in == nil {
		return nil
	}
	out := make([]*Issue, len(in))
	for i, issue := range in {
		if issue == nil {
			continue
		}
		c := *issue
		c.Children = slices.Clone(issue.Children)
		c.DependsOn = slices.Clone(issue.DependsOn)
		c.Blocks = slices.Clone(issue.Blocks)
		c.BlockedBy = slices.Clone(issue.BlockedBy)
		c.Labels = slices.Clone(issue.Labels)
		c.Dependencies = slices.Clone(issue.Dependencies)
		c.Dependents = slices.Clone(issue.Dependents)
		c.Comments = slices.Clone(issue.Comments)
		out[i] = &c
	}
	return out
}

// noteBdInvocation bumps the write generation unless args are a known
// read-only bd command. Unknown commands count as writes.
func noteBdInvocation(args []string) {
	if !bdArgsReadOnly(args) {
		bdWriteGeneration.Add(1)
	}
}

func bdArgsReadOnly(args []string) bool {
	var positional []string
	for _, a := range args {
		if strings.HasPrefix(a, "-") {
			continue
		}
		positional = append(positional, a)
		if len(positional) == 2 {
			break
		}
	}
	if len(positional) == 0 {
		return false
	}
	switch positional[0] {
	case "list", "show", "query", "ready", "blocked", "search", "count", "stats", "version", "where", "info":
		return true
	case "sql":
		if len(positional) < 2 {
			return false
		}
		q := strings.ToUpper(strings.TrimSpace(positional[1]))
		if !strings.HasPrefix(q, "SELECT") || strings.Contains(q, ";") {
			return false
		}
		for _, w := range []string{"INSERT", "UPDATE", "DELETE", "REPLACE", "CALL", "DOLT_"} {
			if strings.Contains(q, w) {
				return false
			}
		}
		return true
	}
	return false
}
