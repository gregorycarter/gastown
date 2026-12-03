package witness

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

type fakeWisp struct {
	ID          string `json:"id"`
	Description string `json:"description"`
	polecat     string
	closed      bool
}

type fakeWispDB struct {
	wisps   []*fakeWisp
	queries []string
	creates int
	failRun string
}

func (f *fakeWispDB) cli() *BdCli {
	return &BdCli{
		Exec: func(_ string, args ...string) (string, error) {
			switch args[0] {
			case "query":
				f.queries = append(f.queries, strings.Join(args[1:], " "))
				var open []*fakeWisp
				for _, w := range f.wisps {
					if w.closed {
						continue
					}
					if strings.Contains(args[1], `label="polecat:`) && !strings.Contains(args[1], `label="polecat:`+w.polecat+`"`) {
						continue
					}
					open = append(open, w)
				}
				out, _ := json.Marshal(open)
				return string(out), nil
			case "create":
				f.creates++
				return `{"id":"hq-wisp-new"}`, nil
			}
			return "", errors.New("unexpected exec " + args[0])
		},
		Run: func(_ string, args ...string) error {
			if args[0] != "close" {
				return errors.New("unexpected run " + args[0])
			}
			if args[1] == f.failRun {
				return errors.New("boom")
			}
			for _, w := range f.wisps {
				if w.ID == args[1] {
					w.closed = true
				}
			}
			return nil
		},
	}
}

func wisp(id, polecat, issue, branch string) *fakeWisp {
	return &fakeWisp{ID: id, polecat: polecat,
		Description: "Verify and cleanup polecat " + polecat + "\nIssue: " + issue + "\nBranch: " + branch}
}

func TestCloseCleanupWispsForBranchClosesOnlyTheExactBranch(t *testing.T) {
	db := &fakeWispDB{wisps: []*fakeWisp{
		wisp("hq-wisp-a", "nitro", "kasb-1", "polecat/nitro/kasb-1+aa"),
		wisp("hq-wisp-b", "nitro", "kasb-1", "polecat/nitro/kasb-1+aa"),
		wisp("hq-wisp-c", "nitro", "kasb-2", "polecat/nitro/kasb-2+bb"),
		wisp("hq-wisp-d", "nitro", "kasb-1", "polecat/nitro/kasb-1+aa-suffix"),
	}}
	dir := t.TempDir()
	closed, err := closeCleanupWispsForBranch(db.cli(), dir, "polecat/nitro/kasb-1+aa", "landed")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Join(closed, ",") != "hq-wisp-a,hq-wisp-b" {
		t.Fatalf("closed %v, want hq-wisp-a,hq-wisp-b", closed)
	}
	if db.wisps[2].closed || db.wisps[3].closed {
		t.Fatalf("a different branch was closed")
	}
	if len(db.queries) == 0 || !strings.Contains(db.queries[0], "ephemeral=true AND label=cleanup AND status=open --limit 0 --json") {
		t.Fatalf("query must search ephemeral wisps without a row cap, got %v", db.queries)
	}
}

func TestCloseCleanupWispsForBranchEmptyBranchIsANoop(t *testing.T) {
	db := &fakeWispDB{wisps: []*fakeWisp{wisp("hq-wisp-a", "nitro", "kasb-1", "")}}
	closed, err := closeCleanupWispsForBranch(db.cli(), t.TempDir(), "  ", "landed")
	if err != nil || len(closed) != 0 || len(db.queries) != 0 {
		t.Fatalf("empty branch must do nothing: closed=%v err=%v queries=%v", closed, err, db.queries)
	}
}

func TestCloseCleanupWispsForBranchReportsPartialFailure(t *testing.T) {
	db := &fakeWispDB{failRun: "hq-wisp-a", wisps: []*fakeWisp{
		wisp("hq-wisp-a", "nitro", "kasb-1", "polecat/nitro/kasb-1+aa"),
		wisp("hq-wisp-b", "nitro", "kasb-1", "polecat/nitro/kasb-1+aa"),
	}}
	closed, err := closeCleanupWispsForBranch(db.cli(), t.TempDir(), "polecat/nitro/kasb-1+aa", "landed")
	if err == nil || strings.Join(closed, ",") != "hq-wisp-b" {
		t.Fatalf("want hq-wisp-b closed and an error, got %v %v", closed, err)
	}
}

func TestCreateCleanupWispReusesAnOpenWispForTheSameBranch(t *testing.T) {
	db := &fakeWispDB{wisps: []*fakeWisp{
		wisp("hq-wisp-a", "nitro", "kasb-1", "polecat/nitro/kasb-1+aa"),
		wisp("hq-wisp-z", "guzzle", "kasb-9", "polecat/nitro/kasb-1+aa"), // another polecat's label
		wisp("hq-wisp-y", "nitro2", "kasb-1", "polecat/nitro/kasb-1+aa"), // a polecat whose name extends nitro
	}}
	id, err := createCleanupWisp(db.cli(), t.TempDir(), "nitro", "kasb-1", "polecat/nitro/kasb-1+aa")
	if err != nil || id != "hq-wisp-a" || db.creates != 0 {
		t.Fatalf("want reuse of hq-wisp-a without create, got id=%s err=%v creates=%d", id, err, db.creates)
	}
	id, err = createCleanupWisp(db.cli(), t.TempDir(), "nitro", "kasb-2", "polecat/nitro/kasb-2+bb")
	if err != nil || id != "hq-wisp-new" || db.creates != 1 {
		t.Fatalf("a new branch must create, got id=%s err=%v creates=%d", id, err, db.creates)
	}
}

func TestCleanupWispBranchParsesTheDescription(t *testing.T) {
	if got := cleanupWispBranch("Verify and cleanup polecat x\nIssue: kasb-1\nBranch:  polecat/x/kasb-1+a \n"); got != "polecat/x/kasb-1+a" {
		t.Fatalf("got %q", got)
	}
	if got := cleanupWispBranch("Verify and cleanup polecat x"); got != "" {
		t.Fatalf("got %q", got)
	}
}
