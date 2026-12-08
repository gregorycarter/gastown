package polecat

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// countingScreenSource is a fake bd client that counts reads.
type countingScreenSource struct {
	mu      sync.Mutex
	issues  map[string]*beads.Issue
	live    []*beads.Issue
	shows   int
	lists   int
	listErr error
}

func (s *countingScreenSource) Show(id string) (*beads.Issue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.shows++
	if issue, ok := s.issues[id]; ok {
		c := *issue
		return &c, nil
	}
	return nil, beads.ErrNotFound
}

func (s *countingScreenSource) ListMergeRequests(opts beads.ListOptions) ([]*beads.Issue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists++
	if s.listErr != nil {
		return nil, s.listErr
	}
	var out []*beads.Issue
	for _, mr := range s.live {
		if mr.Status == opts.Status {
			c := *mr
			out = append(out, &c)
		}
	}
	return out, nil
}

// liveClient mirrors *beads.Beads for the uncached path: FindPendingMRsForIssue
// lists three statuses, and lists again when nothing matched.
type liveClient struct{ *countingScreenSource }

func (c liveClient) FindPendingMRsForIssue(issueID string) ([]*beads.Issue, error) {
	find := func() ([]*beads.Issue, error) {
		var out []*beads.Issue
		for _, status := range []string{"blocked", "in_progress", "open"} {
			issues, err := c.ListMergeRequests(beads.ListOptions{Status: status, Label: "gt:merge-request"})
			if err != nil {
				return nil, err
			}
			for _, issue := range issues {
				if beads.MatchesMRSourceIssue(issue.Description, issueID) {
					out = append(out, issue)
				}
			}
		}
		return out, nil
	}
	out, err := find()
	if err != nil || len(out) > 0 {
		return out, err
	}
	return find()
}

// screenFixture: n idle polecats, each holding a closed active_mr whose
// source was re-slung to another polecat (the reuse screen's common case).
func screenFixture(n int) *countingScreenSource {
	src := &countingScreenSource{issues: map[string]*beads.Issue{}}
	for i := 0; i < n; i++ {
		src.issues[fmt.Sprintf("kasb-wisp-m%d", i)] = &beads.Issue{ID: fmt.Sprintf("kasb-wisp-m%d", i), Status: "closed",
			Description: fmt.Sprintf("branch: polecat/p%d/kasb-s%d\nsource_issue: kasb-s%d\nworker: p%d\n", i, i, i, i)}
		src.issues[fmt.Sprintf("kasb-s%d", i)] = &beads.Issue{ID: fmt.Sprintf("kasb-s%d", i), Status: "in_progress", Assignee: fmt.Sprintf("kasb_core/polecats/other%d", i)}
	}
	return src
}

func screenAssess(reader IssueReader, town IssueReader, i int) ActiveMRAssessment {
	return AssessActiveMR(reader, ActiveMRInput{
		ActiveMR: fmt.Sprintf("kasb-wisp-m%d", i), SourceIssueHint: fmt.Sprintf("kasb-s%d", i),
		RequireGitSafe: true, GitSafe: true, TownReader: town,
		Polecat: fmt.Sprintf("p%d", i), Assignee: fmt.Sprintf("kasb_core/polecats/p%d", i),
		Branch: fmt.Sprintf("polecat/p%d/kasb-s%d", i, i), Quiet: true,
	})
}

// hq-rosbhc: the reuse screen's active_mr assessment lists the live merge
// requests once per screen instead of up to 12 times per candidate, and
// shows each bead at most once; the verdicts are unchanged.
func TestScreenIssueReaderSharesReadsAcrossCandidates(t *testing.T) {
	const n = 28
	direct := screenFixture(n)
	cachedSrc := screenFixture(n)
	s := &screenCache{rig: newRigPassCache()}
	town := &countingScreenSource{issues: map[string]*beads.Issue{}}
	for i := 0; i < n; i++ {
		want := screenAssess(liveClient{direct}, town, i)
		got := screenAssess(s.rigIssueReader(cachedSrc), s.townIssueReader(town), i)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("polecat %d: cached %+v, live %+v", i, got, want)
		}
		if want.Pending || want.ReslungTo == "" {
			t.Fatalf("fixture must exercise the re-slung release: %+v", want)
		}
	}
	t.Logf("polecats=%d live: shows=%d lists=%d (%d bd reads); screen cache: shows=%d lists=%d (%d bd reads)",
		n, direct.shows, direct.lists, direct.shows+direct.lists, cachedSrc.shows, cachedSrc.lists, cachedSrc.shows+cachedSrc.lists)
	if cachedSrc.lists != 3 {
		t.Fatalf("live-MR listings = %d, want 3 (one per status, once per screen)", cachedSrc.lists)
	}
	if cachedSrc.shows != 2*n {
		t.Fatalf("shows = %d, want %d (each MR and source once)", cachedSrc.shows, 2*n)
	}
	if direct.shows+direct.lists <= cachedSrc.shows+cachedSrc.lists {
		t.Fatal("the cache saved nothing")
	}
}

// A failed read is not kept: the next caller retries it, so one bd timeout
// does not poison the whole pass. Not-found is kept.
func TestScreenIssueReaderDoesNotKeepErrors(t *testing.T) {
	src := screenFixture(1)
	src.listErr = errors.New("timeout")
	s := &screenCache{rig: newRigPassCache()}
	r := s.rigIssueReader(src)
	if _, err := r.FindPendingMRsForIssue("kasb-s0"); err == nil {
		t.Fatal("listing error swallowed")
	}
	src.listErr = nil
	if _, err := r.FindPendingMRsForIssue("kasb-s0"); err != nil {
		t.Fatalf("listing not retried: %v", err)
	}
	if _, err := r.Show("kasb-gone"); !errors.Is(err, beads.ErrNotFound) {
		t.Fatalf("Show(missing) = %v", err)
	}
	before := src.shows
	if _, err := r.Show("kasb-gone"); !errors.Is(err, beads.ErrNotFound) || src.shows != before {
		t.Fatalf("not-found not kept: err=%v shows %d -> %d", err, before, src.shows)
	}

	// A sling invalidates the pass's reads.
	end := BeginPass()
	defer end()
	ps := &screenCache{rig: currentPass().rig("/rig")}
	_, _ = ps.rigIssueReader(src).Show("kasb-s0")
	before = src.shows
	InvalidatePassPolecat("/rig", "p0")
	_, _ = ps.rigIssueReader(src).Show("kasb-s0")
	if src.shows != before+1 {
		t.Fatal("InvalidatePassPolecat kept the bead reads")
	}
}
