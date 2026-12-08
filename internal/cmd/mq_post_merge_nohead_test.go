//go:build !windows

package cmd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/git"
	"github.com/steveyegge/gastown/internal/refinery"
	"github.com/steveyegge/gastown/internal/rig"
)

// hq-nd0bpp: operator/no-head MRs record no commit_sha. The lander passes the head it landed with
// --submitted-head; post-merge adopts it only for an empty commit_sha, only with --pre-landing-base and
// only as a full lowercase 40-hex SHA, proves it with the unchanged strict proof, and keeps the MR's
// CommitSHA empty. The close then requires the bead to still record no head.

func setNoHeadPostMergeFlags(t *testing.T, head, landed string) {
	t.Helper()
	oldHead, oldLanded := mqPostMergeSubmittedHead, mqPostMergeLanded
	oldMech, oldRec := mqPostMergeMechanicalLanding, mqPostMergeMechanicalRecord
	t.Cleanup(func() {
		mqPostMergeSubmittedHead, mqPostMergeLanded = oldHead, oldLanded
		mqPostMergeMechanicalLanding, mqPostMergeMechanicalRecord = oldMech, oldRec
	})
	mqPostMergeSubmittedHead, mqPostMergeLanded = head, landed
	mqPostMergeMechanicalLanding, mqPostMergeMechanicalRecord = "", ""
}

func TestRunVerifiedMQPostMergeAdoptsLanderSubmittedHead(t *testing.T) {
	head := strings.Repeat("a", 40)
	base := strings.Repeat("b", 40)
	member := strings.Repeat("c", 40)

	t.Run("no-head MR is proved on the landed head; CommitSHA stays empty", func(t *testing.T) {
		setNoHeadPostMergeFlags(t, head, member)
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mgr := &fakeMQPostMergeManager{mr: mr}
		proof := &fakeMQPostMergeGit{targetTip: member}
		if _, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, mr.ID, true, base); err != nil {
			t.Fatal(err)
		}
		if mr.CommitSHA != "" || mr.AdoptedHead != head || !mgr.postMergeCalled || mgr.postMergeMR.AdoptedHead != head {
			t.Fatalf("want CommitSHA empty and AdoptedHead=%s on the closed snapshot: %+v", head, mr)
		}
		if len(proof.seriesLanded) != 1 || proof.seriesLanded[0] != member || len(proof.seriesBases) != 1 || proof.seriesBases[0] != base ||
			len(proof.ensuredCommits) != 1 || proof.ensuredCommits[0] != head || len(proof.verifiedCommits) != 1 || proof.verifiedCommits[0] != head {
			t.Fatalf("want the strict landed proof on the lander's head: %+v", proof)
		}
	})

	t.Run("failed strict proof still refuses and preserves records", func(t *testing.T) {
		setNoHeadPostMergeFlags(t, head, member)
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mgr := &fakeMQPostMergeManager{mr: mr}
		proof := &fakeMQPostMergeGit{targetTip: member, verifyErr: errors.New("submitted delta does not give the landed tree")}
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, mr.ID, true, base)
		if err == nil || mgr.postMergeCalled || mr.AdoptedHead != "" || mr.MergeCommit != "" {
			t.Fatalf("an unproved no-head MR must not close: err=%v called=%v mr=%+v", err, mgr.postMergeCalled, mr)
		}
	})

	t.Run("recorded head wins; the flag is ignored", func(t *testing.T) {
		setNoHeadPostMergeFlags(t, head, member)
		mr := testMQPostMergeMR()
		recorded := mr.CommitSHA
		mgr := &fakeMQPostMergeManager{mr: mr}
		proof := &fakeMQPostMergeGit{targetTip: member}
		if _, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, mr.ID, true, base); err != nil {
			t.Fatal(err)
		}
		if mr.CommitSHA != recorded || mr.AdoptedHead != "" || proof.ensuredCommits[0] != recorded || proof.verifiedCommits[0] != recorded {
			t.Fatalf("recorded head %s replaced: mr=%+v proof=%+v", recorded, mr, proof)
		}
	})

	t.Run("needs --pre-landing-base", func(t *testing.T) {
		setNoHeadPostMergeFlags(t, head, "")
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mgr := &fakeMQPostMergeManager{mr: mr}
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), &fakeMQPostMergeGit{}, mr.ID, true, "")
		if err == nil || !strings.Contains(err.Error(), "--submitted-head needs --pre-landing-base") || mgr.postMergeCalled {
			t.Fatalf("err=%v called=%v", err, mgr.postMergeCalled)
		}
	})

	t.Run("rejects a short or malformed sha", func(t *testing.T) {
		for _, bad := range []string{"abc1234", strings.Repeat("A", 40), strings.Repeat("g", 40), strings.Repeat("a", 41)} {
			setNoHeadPostMergeFlags(t, bad, member)
			mr := testMQPostMergeMR()
			mr.CommitSHA = ""
			mgr := &fakeMQPostMergeManager{mr: mr}
			_, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), &fakeMQPostMergeGit{}, mr.ID, true, base)
			if err == nil || !strings.Contains(err.Error(), "full lowercase 40-hex") || mgr.postMergeCalled {
				t.Fatalf("%q: err=%v called=%v", bad, err, mgr.postMergeCalled)
			}
		}
	})

	t.Run("no flag: still refuses as before", func(t *testing.T) {
		setNoHeadPostMergeFlags(t, "", member)
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mgr := &fakeMQPostMergeManager{mr: mr}
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), &fakeMQPostMergeGit{}, mr.ID, true, base)
		if err == nil || !strings.Contains(err.Error(), "missing submitted commit_sha") || mgr.postMergeCalled {
			t.Fatalf("err=%v called=%v", err, mgr.postMergeCalled)
		}
	})

	t.Run("refused without a pinned landing (no --landed, no --mechanical-landing)", func(t *testing.T) {
		// v3 review: the unpinned series proof accepts a delta that re-merges onto
		// the tip as a no-op, so an already-landed head on a reused branch would pass.
		setNoHeadPostMergeFlags(t, head, "")
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mgr := &fakeMQPostMergeManager{mr: mr}
		proof := &fakeMQPostMergeGit{targetTip: member}
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, mr.ID, true, base)
		if err == nil || !strings.Contains(err.Error(), "an adopted head needs a pinned landing (--landed or --mechanical-landing)") ||
			mgr.postMergeCalled || mr.AdoptedHead != "" || mr.MergeCommit != "" || len(proof.ensuredCommits) != 0 || len(proof.verifiedCommits) != 0 {
			t.Fatalf("err=%v called=%v mr=%+v proof=%+v", err, mgr.postMergeCalled, mr, proof)
		}
		// A recorded-head MR without --landed is unchanged: the flag is ignored and the proof runs.
		rec := testMQPostMergeMR()
		mgr = &fakeMQPostMergeManager{mr: rec}
		proof = &fakeMQPostMergeGit{targetTip: member}
		if _, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, rec.ID, true, base); err != nil || !mgr.postMergeCalled {
			t.Fatalf("recorded head without --landed: err=%v called=%v", err, mgr.postMergeCalled)
		}
	})

	t.Run("proof refuses an adopted head on an MR that records a head", func(t *testing.T) {
		setNoHeadPostMergeFlags(t, "", member)
		mr := testMQPostMergeMR()
		err := verifyMQPostMergeProofWithBase(&fakeMQPostMergeGit{targetTip: member}, mr, base, head)
		if err == nil || !strings.Contains(err.Error(), "records commit_sha") {
			t.Fatalf("err=%v", err)
		}
	})
}

// mechanicalFakeGit adds the mechanical-landing receipt to the fake proof backend.
type mechanicalFakeGit struct {
	*fakeMQPostMergeGit
	mechSubmitted []string
	mechLanded    []string
}

func (g *mechanicalFakeGit) MechanicalLandingReceipt(_, _, submitted, landed string, _ git.MechanicalRewrite) (string, error) {
	g.mechSubmitted = append(g.mechSubmitted, submitted)
	g.mechLanded = append(g.mechLanded, landed)
	return landed, nil
}

func TestRunVerifiedMQPostMergeAdoptedHeadOnMechanicalLanding(t *testing.T) {
	head := strings.Repeat("a", 40)
	base := strings.Repeat("b", 40)
	landed := strings.Repeat("e", 40)
	setNoHeadPostMergeFlags(t, head, "")
	record := filepath.Join(t.TempDir(), "mech.json")
	if err := os.WriteFile(record, []byte(`{"paths":["db/migrations/0002.sql"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	mqPostMergeMechanicalLanding, mqPostMergeMechanicalRecord = landed, record

	mr := testMQPostMergeMR()
	mr.CommitSHA = ""
	mgr := &fakeMQPostMergeManager{mr: mr}
	proof := &mechanicalFakeGit{fakeMQPostMergeGit: &fakeMQPostMergeGit{}}
	if _, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, mr.ID, true, base); err != nil {
		t.Fatal(err)
	}
	if len(proof.mechSubmitted) != 1 || proof.mechSubmitted[0] != head || proof.mechLanded[0] != landed ||
		proof.ensuredCommits[0] != head || mr.MergeCommit != landed || mr.CommitSHA != "" || mr.AdoptedHead != head {
		t.Fatalf("mechanical proof must run on the adopted head: proof=%+v mr=%+v", proof, mr)
	}
}

// Branch cleanup never leases a delete on an adopted head: the MR is kept, not deleted.
func TestCleanupMQPostMergeBranchKeepsBranchForAdoptedHead(t *testing.T) {
	head := strings.Repeat("a", 40)
	mr := testMQPostMergeMR()
	mr.CommitSHA = ""
	mr.AdoptedHead = head
	g := &fakeMQPostMergeGit{remoteTip: head, localHead: head}
	cleanup, err := cleanupMQPostMergeBranch(t.TempDir(), g, mr, false)
	if err != nil || !cleanup.NoRecordedHead || cleanup.RemoteDeleted || cleanup.LocalDeleted || len(g.deletedBranches) != 0 || len(g.localDeleted) != 0 {
		t.Fatalf("adopted head must keep the branch: cleanup=%+v err=%v git=%+v", cleanup, err, g)
	}
	// --skip-branch-delete still reports as before.
	cleanup, err = cleanupMQPostMergeBranch(t.TempDir(), g, mr, true)
	if err != nil || !cleanup.Skipped || cleanup.NoRecordedHead {
		t.Fatalf("skip flag: cleanup=%+v err=%v", cleanup, err)
	}
}

// ---------------------------------------------------------------------------
// End to end: the real refinery.Manager (FindMRForPostMerge, PostMergeMR,
// closeTerminalMR, closeMergedWorkBead) over a stateful stub bd on PATH.
// ---------------------------------------------------------------------------

// statefulBDStub is a minimal file-backed bd: show/update/close/label on
// per-issue directories, everything else answers []. Every call is logged.
// Descriptions must not contain double quotes or backslashes.
const statefulBDStub = `#!/bin/sh
S="$FAKE_BD_STATE"
printf '%s\n' "$*" >> "$S/calls.log"
if [ "${1:-}" = "--allow-stale" ]; then
  if [ "${2:-}" = "version" ]; then echo "Error: unknown flag: --allow-stale" >&2; exit 0; fi
  shift
fi
# Descriptions here hold no quotes or backslashes; only newlines need escaping.
esc() { awk 'BEGIN{ORS=""} {if (NR>1) print "\\n"; print}' "$1"; }
emit() {
  d="$S/issues/$1"
  labels=$(awk 'BEGIN{ORS=""} NF {if (n++) print ","; print "\"" $0 "\""}' "$d/labels")
  printf '{"id":"%s","title":"%s","status":"%s","priority":1,"issue_type":"%s","created_at":"2026-12-08T00:00:00Z","updated_at":"2026-12-08T00:00:00Z","labels":[%s],"description":"' \
    "$1" "$(cat "$d/title")" "$(cat "$d/status")" "$(cat "$d/type")" "$labels"
  esc "$d/description"
  printf '"}'
}
cmd=${1:-}; shift
case "$cmd" in
  show)
    id=$1
    if [ -d "$S/issues/$id" ]; then printf '['; emit "$id"; printf ']\n'; else printf '[]\n'; fi ;;
  update)
    id=$1; shift; d="$S/issues/$id"
    [ -d "$d" ] || { echo "no issue $id" >&2; exit 1; }
    for a in "$@"; do
      case "$a" in
        --body-file=-) cat > "$d/description" ;;
        --status=*) printf '%s' "${a#--status=}" > "$d/status" ;;
        --add-label=*) printf '%s\n' "${a#--add-label=}" >> "$d/labels" ;;
        --remove-label=*) grep -vxF -- "${a#--remove-label=}" "$d/labels" > "$d/labels.tmp"; mv "$d/labels.tmp" "$d/labels" ;;
      esac
    done
    printf '[]\n' ;;
  close)
    for a in "$@"; do
      case "$a" in
        --reason=*) reason=${a#--reason=} ;;
        --*) ;;
        *) ids="${ids:-} $a" ;;
      esac
    done
    for id in $ids; do
      d="$S/issues/$id"
      [ -d "$d" ] || { echo "no issue $id" >&2; exit 1; }
      printf 'closed' > "$d/status"; printf '%s' "${reason:-}" > "$d/close_reason"
    done
    printf '[]\n' ;;
  *) printf '[]\n' ;;
esac
`

type stubBeadStore struct {
	t   *testing.T
	dir string
}

func installStatefulBDStub(t *testing.T) *stubBeadStore {
	t.Helper()
	beads.ResetBdAllowStaleCacheForTest()
	t.Cleanup(beads.ResetBdAllowStaleCacheForTest)
	bin := t.TempDir()
	state := t.TempDir()
	if err := os.MkdirAll(filepath.Join(state, "issues"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "bd"), []byte(statefulBDStub), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAKE_BD_STATE", state)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return &stubBeadStore{t: t, dir: state}
}

func (s *stubBeadStore) put(id, issueType, status, description string, labels ...string) {
	s.t.Helper()
	d := filepath.Join(s.dir, "issues", id)
	if err := os.MkdirAll(d, 0o755); err != nil {
		s.t.Fatal(err)
	}
	labelText := ""
	if len(labels) > 0 {
		labelText = strings.Join(labels, "\n") + "\n"
	}
	for name, value := range map[string]string{"title": id, "type": issueType, "status": status, "description": description, "labels": labelText} {
		if err := os.WriteFile(filepath.Join(d, name), []byte(value), 0o644); err != nil {
			s.t.Fatal(err)
		}
	}
}

func (s *stubBeadStore) read(id, name string) string {
	s.t.Helper()
	b, err := os.ReadFile(filepath.Join(s.dir, "issues", id, name))
	if err != nil && !os.IsNotExist(err) {
		s.t.Fatal(err)
	}
	return string(b)
}

func (s *stubBeadStore) calls() string {
	b, _ := os.ReadFile(filepath.Join(s.dir, "calls.log"))
	return string(b)
}

func (s *stubBeadStore) appendDescription(id, line string) {
	s.t.Helper()
	p := filepath.Join(s.dir, "issues", id, "description")
	cur, err := os.ReadFile(p)
	if err != nil {
		s.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(strings.TrimRight(string(cur), "\n")+"\n"+line), 0o644); err != nil {
		s.t.Fatal(err)
	}
}

// raceFakeGit runs a hook inside the strict proof: after FindMRForPostMerge read
// the MR snapshot and before the close re-reads the bead.
type raceFakeGit struct {
	*fakeMQPostMergeGit
	duringProof func()
}

func (g *raceFakeGit) SubmittedSeriesLandedReceipt(remote, branch, commit, base, landed string) (string, error) {
	if g.duringProof != nil {
		g.duringProof()
	}
	return g.fakeMQPostMergeGit.SubmittedSeriesLandedReceipt(remote, branch, commit, base, landed)
}

func newStubRefineryManager(t *testing.T) (*refinery.Manager, string) {
	t.Helper()
	rigPath := filepath.Join(t.TempDir(), "testrig")
	if err := os.MkdirAll(filepath.Join(rigPath, ".runtime"), 0o755); err != nil {
		t.Fatal(err)
	}
	mgr := refinery.NewManager(&rig.Rig{Name: "testrig", Path: rigPath})
	mgr.SetOutput(io.Discard)
	return mgr, rigPath
}

const (
	e2eMR     = "kasb-wisp-nd0e2e"
	e2eSource = "kasb-nd0src"
	e2eBranch = "operator/nd0bpp-e2e"
)

func putE2EBeads(store *stubBeadStore, commitLine string) {
	desc := "branch: " + e2eBranch + "\ntarget: main\nsource_issue: " + e2eSource + "\nrig: testrig\nworker: operator"
	if commitLine != "" {
		desc += "\n" + commitLine
	}
	// The lander marks batch MRs in_progress before its push (hq-d1ha3h).
	store.put(e2eMR, "task", "in_progress", desc, "gt:merge-request")
	store.put(e2eSource, "task", "in_progress", "Operator change", "awaiting-merge:"+e2eMR)
}

func TestMQPostMergeEndToEndNoHeadMR(t *testing.T) {
	head := strings.Repeat("a", 40)
	base := strings.Repeat("b", 40)
	member := strings.Repeat("c", 40)

	t.Run("no-head MR and its source close once the strict proof passes", func(t *testing.T) {
		store := installStatefulBDStub(t)
		putE2EBeads(store, "")
		setNoHeadPostMergeFlags(t, head, member)
		mgr, rigPath := newStubRefineryManager(t)
		proof := &fakeMQPostMergeGit{targetTip: member}

		result, cleanup, err := runVerifiedMQPostMergeWithBase(mgr, rigPath, proof, e2eMR, true, base)
		if err != nil {
			t.Fatalf("post-merge: %v\ncalls:\n%s", err, store.calls())
		}
		if !result.MRClosed || !result.SourceIssueClosed || result.SourceIssueID != e2eSource || !cleanup.Skipped {
			t.Fatalf("result=%+v cleanup=%+v", result, cleanup)
		}
		if store.read(e2eMR, "status") != "closed" || store.read(e2eMR, "close_reason") != string(refinery.CloseReasonMerged) {
			t.Fatalf("MR bead not closed as merged: status=%q reason=%q", store.read(e2eMR, "status"), store.read(e2eMR, "close_reason"))
		}
		mrDesc := store.read(e2eMR, "description")
		if !strings.Contains(mrDesc, "merge_commit: "+member) || strings.Contains(mrDesc, "commit_sha:") {
			t.Fatalf("MR bead must record the landed commit and still no commit_sha:\n%s", mrDesc)
		}
		if store.read(e2eSource, "status") != "closed" || !strings.Contains(store.read(e2eSource, "close_reason"), "Merged in "+e2eMR) ||
			!strings.Contains(store.read(e2eSource, "close_reason"), "commit_sha: "+member) {
			t.Fatalf("source not closed by the merge: status=%q reason=%q", store.read(e2eSource, "status"), store.read(e2eSource, "close_reason"))
		}
		if strings.Contains(store.read(e2eSource, "labels"), "awaiting-merge:") {
			t.Fatalf("awaiting-merge hold not released: %q", store.read(e2eSource, "labels"))
		}
		if proof.ensuredCommits[0] != head || proof.seriesLanded[0] != member || proof.seriesBases[0] != base {
			t.Fatalf("proof did not run on the adopted head: %+v", proof)
		}
	})

	t.Run("a head recorded between proof and close is refused", func(t *testing.T) {
		store := installStatefulBDStub(t)
		putE2EBeads(store, "")
		setNoHeadPostMergeFlags(t, head, member)
		mgr, rigPath := newStubRefineryManager(t)
		late := strings.Repeat("f", 40)
		proof := &raceFakeGit{
			fakeMQPostMergeGit: &fakeMQPostMergeGit{targetTip: member},
			duringProof:        func() { store.appendDescription(e2eMR, "commit_sha: "+late) },
		}

		_, _, err := runVerifiedMQPostMergeWithBase(mgr, rigPath, proof, e2eMR, true, base)
		if err == nil || !strings.Contains(err.Error(), "MR recorded a head after the proof") {
			t.Fatalf("err=%v, want refusal for a head recorded after the proof", err)
		}
		if store.read(e2eMR, "status") != "in_progress" || store.read(e2eSource, "status") != "in_progress" {
			t.Fatalf("refused close must change nothing: MR=%q source=%q", store.read(e2eMR, "status"), store.read(e2eSource, "status"))
		}
		if strings.Contains(store.read(e2eMR, "description"), "merge_commit:") {
			t.Fatal("refused close wrote merge metadata")
		}
	})

	t.Run("adopted head without a pinned landing is refused and changes nothing", func(t *testing.T) {
		// The v3 review scenario: a reused operator branch still holds an already
		// landed head, and the member is proved without --landed.
		store := installStatefulBDStub(t)
		putE2EBeads(store, "")
		setNoHeadPostMergeFlags(t, head, "")
		mgr, rigPath := newStubRefineryManager(t)
		proof := &fakeMQPostMergeGit{targetTip: member}
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, rigPath, proof, e2eMR, true, base)
		if err == nil || !strings.Contains(err.Error(), "needs a pinned landing") ||
			store.read(e2eMR, "status") != "in_progress" || store.read(e2eSource, "status") != "in_progress" ||
			strings.Contains(store.read(e2eMR, "description"), "merge_commit:") || len(proof.ensuredCommits) != 0 {
			t.Fatalf("err=%v MR=%q source=%q proof=%+v", err, store.read(e2eMR, "status"), store.read(e2eSource, "status"), proof)
		}
	})

	t.Run("no-head MR without the flag is still refused", func(t *testing.T) {
		store := installStatefulBDStub(t)
		putE2EBeads(store, "")
		setNoHeadPostMergeFlags(t, "", member)
		mgr, rigPath := newStubRefineryManager(t)
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, rigPath, &fakeMQPostMergeGit{targetTip: member}, e2eMR, true, base)
		if err == nil || !strings.Contains(err.Error(), "missing submitted commit_sha") ||
			store.read(e2eMR, "status") != "in_progress" || store.read(e2eSource, "status") != "in_progress" {
			t.Fatalf("err=%v MR=%q source=%q", err, store.read(e2eMR, "status"), store.read(e2eSource, "status"))
		}
	})
}

func TestMQPostMergeEndToEndRecordedHeadUnchanged(t *testing.T) {
	recorded := strings.Repeat("d", 40)
	other := strings.Repeat("a", 40)
	base := strings.Repeat("b", 40)
	member := strings.Repeat("c", 40)

	for _, flag := range []string{"", other} {
		name := map[bool]string{true: "without --submitted-head", false: "with --submitted-head (ignored)"}[flag == ""]
		t.Run("closes on the recorded head "+name, func(t *testing.T) {
			store := installStatefulBDStub(t)
			putE2EBeads(store, "commit_sha: "+recorded)
			setNoHeadPostMergeFlags(t, flag, member)
			mgr, rigPath := newStubRefineryManager(t)
			proof := &fakeMQPostMergeGit{targetTip: member}

			result, _, err := runVerifiedMQPostMergeWithBase(mgr, rigPath, proof, e2eMR, true, base)
			if err != nil {
				t.Fatal(err)
			}
			if result.MR.CommitSHA != recorded || result.MR.AdoptedHead != "" || proof.ensuredCommits[0] != recorded {
				t.Fatalf("recorded head must be proved unchanged: mr=%+v proof=%+v", result.MR, proof)
			}
			if !result.MRClosed || !result.SourceIssueClosed || store.read(e2eMR, "status") != "closed" || store.read(e2eSource, "status") != "closed" {
				t.Fatalf("result=%+v MR=%q source=%q", result, store.read(e2eMR, "status"), store.read(e2eSource, "status"))
			}
		})
	}

	t.Run("a recorded head that changes before the close is still refused", func(t *testing.T) {
		store := installStatefulBDStub(t)
		putE2EBeads(store, "commit_sha: "+recorded)
		setNoHeadPostMergeFlags(t, "", member)
		mgr, rigPath := newStubRefineryManager(t)
		proof := &raceFakeGit{
			fakeMQPostMergeGit: &fakeMQPostMergeGit{targetTip: member},
			duringProof: func() {
				putE2EBeads(store, "commit_sha: "+other)
			},
		}
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, rigPath, proof, e2eMR, true, base)
		if err == nil || !strings.Contains(err.Error(), "changed after merge proof: commit_sha=") ||
			store.read(e2eMR, "status") != "in_progress" || store.read(e2eSource, "status") != "in_progress" {
			t.Fatalf("err=%v MR=%q source=%q", err, store.read(e2eMR, "status"), store.read(e2eSource, "status"))
		}
	})
}
