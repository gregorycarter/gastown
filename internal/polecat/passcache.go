package polecat

import (
	"errors"
	"strings"
	"sync"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/git"
)

// kasb-fxi7k: one daemon scheduler pass used to spend 120-225 s per dispatch
// walking idle polecats one at a time (agent bead, a full merge-request scan
// and a GitHub ls-remote per polecat) and re-listing every polecat (about 180
// bd calls) before each dispatch. The pass cache keeps those reads for the
// length of one `gt scheduler run` dispatch.
//
// Safety contract: everything here feeds SCREENING only (FindIdlePolecat and
// the broken-idle reclaim candidate filter). ReuseIdlePolecat and
// ReclaimBrokenIdlePolecat take the per-polecat lock and re-decide from fresh
// bead and git state, so a stale cached "reusable" can at worst cost a
// fallback allocation, never hand out a worktree with unpushed work.

// passCache is the process-wide cache for the active pass, or nil.
var (
	passMu     sync.Mutex
	activePass *passCache
)

type passCache struct {
	mu   sync.Mutex
	rigs map[string]*rigPassCache // keyed by rig path
}

type rigPassCache struct {
	mu       sync.Mutex
	polecats map[string]*Polecat     // List() entries; absent = load on next List
	verdicts map[string]screenResult // reuse screen verdicts keyed by name+state
	refused  map[string]bool         // reuse refused by the live gate this pass
	mrIndex  *mrBranchIndex
	tips     map[string]*remoteTipSnapshot // keyed by ls-remote target

	// hq-rosbhc: the active_mr assessment's reads (MR, source bead, the
	// source's live MRs), shared by every polecat a screen looks at.
	rigReads  *issueReadCache // the rig database (Manager.beads)
	townReads *issueReadCache // the town database (agent beads)
}

type screenResult struct {
	reusable bool
}

type mrBranchIndex struct {
	once   sync.Once
	byName map[string]*beads.Issue
	err    error
}

type remoteTipSnapshot struct {
	once sync.Once
	tips map[string]string // branch -> sha
	ok   bool
}

// BeginPass turns on the pass cache for this process. The returned func ends
// it. Passes do not nest: a second BeginPass while one is active is a no-op
// whose end func does nothing.
func BeginPass() (end func()) {
	passMu.Lock()
	defer passMu.Unlock()
	if activePass != nil {
		return func() {}
	}
	p := &passCache{rigs: make(map[string]*rigPassCache)}
	activePass = p
	return func() {
		passMu.Lock()
		defer passMu.Unlock()
		if activePass == p {
			activePass = nil
		}
	}
}

// PassActive reports whether a pass cache is on (for tests and diagnostics).
func PassActive() bool { return currentPass() != nil }

// MarkPassReuseRefused records that the live reuse gate refused a polecat the
// screen had picked, so later dispatches in this pass skip it instead of
// picking it again (the old serial walk re-screened live and moved on).
func MarkPassReuseRefused(rigPath, name string) {
	p := currentPass()
	if p == nil {
		return
	}
	r := p.rig(rigPath)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refused[name] = true
	delete(r.polecats, name)
}

func currentPass() *passCache {
	passMu.Lock()
	defer passMu.Unlock()
	return activePass
}

func (p *passCache) rig(rigPath string) *rigPassCache {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.rigs[rigPath]
	if r == nil {
		r = newRigPassCache()
		p.rigs[rigPath] = r
	}
	return r
}

func newRigPassCache() *rigPassCache {
	return &rigPassCache{
		polecats:  make(map[string]*Polecat),
		verdicts:  make(map[string]screenResult),
		refused:   make(map[string]bool),
		tips:      make(map[string]*remoteTipSnapshot),
		rigReads:  newIssueReadCache(),
		townReads: newIssueReadCache(),
	}
}

// InvalidatePassPolecat drops one polecat's cached entry and screen verdicts
// so the next List or screen reloads it. Call it after a sling allocated or
// changed that polecat.
func InvalidatePassPolecat(rigPath, name string) {
	p := currentPass()
	if p == nil {
		return
	}
	r := p.rig(rigPath)
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.polecats, name)
	for key := range r.verdicts {
		if verdictName(key) == name {
			delete(r.verdicts, key)
		}
	}
	// A sling changed bead and MR state: the next screen reads it afresh
	// (once per screen, not once per polecat).
	r.rigReads = newIssueReadCache()
	r.townReads = newIssueReadCache()
}

// InvalidatePassPolecatAllRigs drops a polecat name from every rig's cache.
// The dispatcher knows the polecat name but not the rig path; a same-named
// polecat in another rig is merely reloaded.
func InvalidatePassPolecatAllRigs(name string) {
	p := currentPass()
	if p == nil {
		return
	}
	p.mu.Lock()
	paths := make([]string, 0, len(p.rigs))
	for path := range p.rigs {
		paths = append(paths, path)
	}
	p.mu.Unlock()
	for _, path := range paths {
		InvalidatePassPolecat(path, name)
	}
}

// InvalidatePass drops everything cached in the active pass (used when a
// dispatch failed part-way and what it changed is not known).
func InvalidatePass() {
	p := currentPass()
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rigs = make(map[string]*rigPassCache)
}

func verdictKey(name string, state State) string { return name + "\x00" + string(state) }

func verdictName(key string) string {
	name, _, _ := strings.Cut(key, "\x00")
	return name
}

// screenCache is what one reuse screen reads through: the active pass's rig
// cache, or a throwaway one scoped to a single FindIdlePolecat call.
type screenCache struct {
	rig *rigPassCache
}

func (m *Manager) newScreenCache() *screenCache {
	if p := currentPass(); p != nil {
		return &screenCache{rig: p.rig(m.rig.Path)}
	}
	return &screenCache{rig: newRigPassCache()}
}

func (s *screenCache) verdict(name string, state State) (screenResult, bool) {
	s.rig.mu.Lock()
	defer s.rig.mu.Unlock()
	if s.rig.refused[name] {
		return screenResult{reusable: false}, true
	}
	v, ok := s.rig.verdicts[verdictKey(name, state)]
	return v, ok
}

func (s *screenCache) storeVerdict(name string, state State, v screenResult) {
	s.rig.mu.Lock()
	defer s.rig.mu.Unlock()
	s.rig.verdicts[verdictKey(name, state)] = v
}

// findMRForBranchAny answers beads.FindMRForBranchAny from one merge-request
// listing per screen/pass. It keeps the first match in listing order, exactly
// as the live lookup does. An MR created after the listing is missed, which
// only removes target-ref evidence. Either way this is a screen: the live
// reuse gate decides.
func (s *screenCache) findMRForBranchAny(bd *beads.Beads, branch string) (*beads.Issue, error) {
	s.rig.mu.Lock()
	idx := s.rig.mrIndex
	if idx == nil {
		idx = &mrBranchIndex{}
		s.rig.mrIndex = idx
	}
	s.rig.mu.Unlock()
	defer func() {
		// A failed listing is not kept: the next screen retries it, so one
		// bd timeout cannot mark every candidate unreadable for the pass.
		if idx.err != nil {
			s.rig.mu.Lock()
			if s.rig.mrIndex == idx {
				s.rig.mrIndex = nil
			}
			s.rig.mu.Unlock()
		}
	}()
	idx.once.Do(func() {
		issues, err := bd.ListMergeRequests(beads.ListOptions{Status: "all", Label: "gt:merge-request"})
		if err != nil {
			idx.err = err
			return
		}
		idx.byName = make(map[string]*beads.Issue, len(issues))
		for _, issue := range issues {
			b, ok := mrDescriptionBranch(issue.Description)
			if !ok {
				continue
			}
			if _, seen := idx.byName[b]; !seen {
				idx.byName[b] = issue
			}
		}
	})
	if idx.err != nil {
		return nil, idx.err
	}
	return idx.byName[branch], nil
}

// mrDescriptionBranch mirrors findMRForBranch's match, which requires the
// description to start with "branch: <name>\n".
func mrDescriptionBranch(desc string) (string, bool) {
	rest, ok := strings.CutPrefix(desc, "branch: ")
	if !ok {
		return "", false
	}
	name, _, found := strings.Cut(rest, "\n")
	if !found || name == "" {
		return "", false
	}
	return name, true
}

// remoteTipLookup answers polecat-branch tips on a remote from one
// `ls-remote --refs <target> refs/heads/polecat/*` per screen/pass. Other
// branches, or a failed snapshot, fall back to a live ls-remote. A tip read
// earlier in the pass can only be older than the live one; the reuse gate
// re-reads it live before reusing.
//
// The pass cache is keyed by rig path only; every Manager reaching it inside
// a scheduler pass is built with tmux (polecat_spawn.go).
func (s *screenCache) remoteTipLookup(g *git.Git) git.RemoteTipLookup {
	return func(target, branch string) (string, bool) {
		if !strings.HasPrefix(branch, "polecat/") {
			return "", false
		}
		s.rig.mu.Lock()
		snap := s.rig.tips[target]
		if snap == nil {
			snap = &remoteTipSnapshot{}
			s.rig.tips[target] = snap
		}
		s.rig.mu.Unlock()
		snap.once.Do(func() {
			refs, err := g.ListRemoteRefsWithHashes(target, "refs/heads/polecat/")
			if err != nil {
				return
			}
			snap.tips = make(map[string]string, len(refs))
			for _, ref := range refs {
				if name, ok := strings.CutPrefix(ref.Name, "refs/heads/"); ok {
					snap.tips[name] = ref.Hash
				}
			}
			snap.ok = true
		})
		if !snap.ok {
			// Not kept: a later screen (maybe from a healthier worktree)
			// tries the snapshot again; this one asks the remote live.
			s.rig.mu.Lock()
			if s.rig.tips[target] == snap {
				delete(s.rig.tips, target)
			}
			s.rig.mu.Unlock()
			return "", false
		}
		return snap.tips[branch], true
	}
}

// cachedList returns the pass's polecat list for this rig, loading only names
// with no cached entry. Directory membership is re-read every call (cheap), so
// new and removed polecats are always seen.
func (r *rigPassCache) cachedList(names []string, load func(string) (*Polecat, error)) []*Polecat {
	results := make([]*Polecat, len(names))
	var missing []int
	present := make(map[string]bool, len(names))
	for _, name := range names {
		present[name] = true
	}
	r.mu.Lock()
	// A removed directory drops its entry, so a polecat later re-created
	// under the same name is loaded fresh.
	for name := range r.polecats {
		if !present[name] {
			delete(r.polecats, name)
		}
	}
	for i, name := range names {
		if p, ok := r.polecats[name]; ok {
			c := *p
			results[i] = &c
		} else {
			missing = append(missing, i)
		}
	}
	r.mu.Unlock()

	var wg sync.WaitGroup
	for _, idx := range missing {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p, err := load(names[idx])
			if err != nil {
				return
			}
			results[idx] = p
		}(idx)
	}
	wg.Wait()

	r.mu.Lock()
	for _, idx := range missing {
		if p := results[idx]; p != nil {
			c := *p
			r.polecats[names[idx]] = &c
		}
	}
	r.mu.Unlock()
	return results
}

// hq-rosbhc: the reuse screen ran AssessActiveMR once per candidate against
// the live bd client. For a candidate whose active_mr is terminal or missing
// that is a Show of the MR, two or three Shows of its source bead and up to
// three FindPendingMRsForIssue calls, each listing the merge requests in
// three statuses (and again when the result is empty): about 20 bd calls per
// polecat. The screen now reads through issueReadCache: each bead is shown
// at most once per screen/pass and the rig's live merge requests are listed
// once, whatever the number of candidates. Screening only: the live reuse
// gate (screen == nil) still reads everything fresh under the polecat lock.

// screenReadSource is what the cache reads through; *beads.Beads has both.
type screenReadSource interface {
	Show(id string) (*beads.Issue, error)
	ListMergeRequests(opts beads.ListOptions) ([]*beads.Issue, error)
}

type issueReadCache struct {
	mu    sync.Mutex
	shows map[string]*showRead
	live  *liveMRRead
}

type showRead struct {
	once  sync.Once
	issue *beads.Issue
	err   error
}

type liveMRRead struct {
	once sync.Once
	mrs  []*beads.Issue
	err  error
}

func newIssueReadCache() *issueReadCache {
	return &issueReadCache{shows: make(map[string]*showRead)}
}

// screenIssueReader implements IssueReader and SourceMRLister for
// AssessActiveMR from an issueReadCache.
type screenIssueReader struct {
	src   screenReadSource
	cache *issueReadCache
}

func (s *screenCache) rigIssueReader(src screenReadSource) *screenIssueReader {
	s.rig.mu.Lock()
	defer s.rig.mu.Unlock()
	return &screenIssueReader{src: src, cache: s.rig.rigReads}
}

func (s *screenCache) townIssueReader(src screenReadSource) *screenIssueReader {
	s.rig.mu.Lock()
	defer s.rig.mu.Unlock()
	return &screenIssueReader{src: src, cache: s.rig.townReads}
}

// Show returns the memoised read of id. A found issue or beads.ErrNotFound is
// kept; any other error is returned and dropped, so the next caller retries.
func (r *screenIssueReader) Show(id string) (*beads.Issue, error) {
	id = strings.TrimSpace(id)
	c := r.cache
	c.mu.Lock()
	e := c.shows[id]
	if e == nil {
		e = &showRead{}
		c.shows[id] = e
	}
	c.mu.Unlock()
	e.once.Do(func() { e.issue, e.err = r.src.Show(id) })
	if e.err != nil && !errors.Is(e.err, beads.ErrNotFound) {
		c.mu.Lock()
		if c.shows[id] == e {
			delete(c.shows, id)
		}
		c.mu.Unlock()
	}
	if e.issue != nil {
		copied := *e.issue
		return &copied, e.err
	}
	return nil, e.err
}

// FindPendingMRsForIssue answers beads.FindPendingMRsForIssue from one
// listing of the rig's live (blocked, in_progress, open) merge requests.
func (r *screenIssueReader) FindPendingMRsForIssue(issueID string) ([]*beads.Issue, error) {
	c := r.cache
	c.mu.Lock()
	l := c.live
	if l == nil {
		l = &liveMRRead{}
		c.live = l
	}
	c.mu.Unlock()
	l.once.Do(func() {
		seen := map[string]bool{}
		for _, status := range []string{"blocked", "in_progress", "open"} {
			issues, err := r.src.ListMergeRequests(beads.ListOptions{Status: status, Label: "gt:merge-request"})
			if err != nil {
				l.mrs, l.err = nil, err
				return
			}
			for _, issue := range issues {
				if issue != nil && !seen[issue.ID] {
					seen[issue.ID] = true
					l.mrs = append(l.mrs, issue)
				}
			}
		}
	})
	if l.err != nil {
		c.mu.Lock()
		if c.live == l {
			c.live = nil
		}
		c.mu.Unlock()
		return nil, l.err
	}
	var out []*beads.Issue
	for _, mr := range l.mrs {
		if beads.MatchesMRSourceIssue(mr.Description, issueID) {
			copied := *mr
			out = append(out, &copied)
		}
	}
	return out, nil
}
