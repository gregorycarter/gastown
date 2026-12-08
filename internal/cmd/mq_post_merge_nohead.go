package cmd

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/steveyegge/gastown/internal/refinery"
)

// hq-nd0bpp: operator MRs and MRs submitted without a head record no
// submitted commit_sha, so the submitted-head proof cannot run and
// `gt mq post-merge` refused them; their landed source beads stayed
// in_progress. Such an MR is proved by a landed sha instead. Candidates, in
// order:
//
//  1. the landed sha the caller passed (--landed, then --mechanical-landing);
//  2. the newest "HH:MM:SSZ LANDED <mr> (<src>, <who>): <sha> -> <target> <sha>"
//     line for this MR in <town>/logs/<rig>_land.log (the log is dateless, so
//     only the MR id and target tie a line to this landing);
//  3. the newest commit on the target whose message names the source bead.
//
// A candidate is accepted only when it is a commit on a freshly fetched
// target tip (the tip itself or an ancestor). Nothing verified: refuse.

// mqPostMergeLandedGit is the git surface the no-head proof needs. It is
// optional: a backend without it cannot prove a no-head MR, which refuses.
type mqPostMergeLandedGit interface {
	FetchTargetTip(remote, branch string) (string, error)
	CommitOnTip(sha, tip string) (string, error)
	IssueCommitOnTip(tip, issueID string) (string, error)
}

// mqPostMergeLogf reports which landed sha proved a no-head MR, or why each
// candidate was rejected. Tests replace it.
var mqPostMergeLogf = func(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "post-merge: "+format+"\n", args...)
}

// mqLandLogLine matches one lander LANDED line:
// "16:39:27Z LANDED kasb-wisp-9sjq9x (kasb-qyar.384, operator): 21c64b721 -> main 9bb3da561".
var mqLandLogLine = regexp.MustCompile(`^\d{2}:\d{2}:\d{2}Z LANDED (\S+) \(([^,()]*), [^()]*\): ([0-9a-f]{7,64}) -> (\S+) ([0-9a-f]{7,64})\s*$`)

// mqLandLogPath is <town>/logs/<rig>_land.log for a rig at <town>/<rig>.
func mqLandLogPath(rigPath string) string {
	rigPath = filepath.Clean(rigPath)
	return filepath.Join(filepath.Dir(rigPath), "logs", filepath.Base(rigPath)+"_land.log")
}

// landLogLandedSHA returns the landed sha of the newest LANDED line for mrID
// onto target. A line naming a different source bead than sourceIssue (when
// both are known) is not this MR's landing and is skipped.
func landLogLandedSHA(path, mrID, sourceIssue, target string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	var found, mismatch string
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.Contains(line, " LANDED "+mrID+" ") {
			continue
		}
		m := mqLandLogLine.FindStringSubmatch(line)
		if m == nil || m[1] != mrID || m[4] != target {
			continue
		}
		if src := strings.TrimSpace(m[2]); sourceIssue != "" && src != "" && src != sourceIssue {
			mismatch = fmt.Sprintf("newest LANDED line names source %s, not %s", src, sourceIssue)
			found = ""
			continue
		}
		found, mismatch = m[5], ""
	}
	if err := scanner.Err(); err != nil {
		return "", err
	}
	if found == "" {
		if mismatch != "" {
			return "", errors.New(mismatch)
		}
		return "", fmt.Errorf("no LANDED %s line onto %s", mrID, target)
	}
	return found, nil
}

type mqLandedCandidate struct {
	source string
	sha    string
}

// verifyNoHeadMQPostMergeLanding returns the verified landed sha for an MR
// with no submitted commit_sha, or an error listing why each source failed.
func verifyNoHeadMQPostMergeLanding(rigGit mqPostMergeGit, rigPath string, mr *refinery.MergeRequest, target string) (string, error) {
	lg, ok := rigGit.(mqPostMergeLandedGit)
	if !ok {
		return "", fmt.Errorf("this git backend cannot verify a landed sha")
	}
	var reasons []string
	reject := func(source, why string) {
		reasons = append(reasons, source+": "+why)
		mqPostMergeLogf("MR %s (no submitted head): %s rejected: %s", mr.ID, source, why)
	}

	var candidates []mqLandedCandidate
	if sha := strings.TrimSpace(mqPostMergeLanded); sha != "" {
		candidates = append(candidates, mqLandedCandidate{"--landed", sha})
	}
	if sha := strings.TrimSpace(mqPostMergeMechanicalLanding); sha != "" {
		candidates = append(candidates, mqLandedCandidate{"--mechanical-landing", sha})
	}
	if strings.TrimSpace(rigPath) != "" {
		path := mqLandLogPath(rigPath)
		if sha, err := landLogLandedSHA(path, mr.ID, strings.TrimSpace(mr.IssueID), target); err != nil {
			reject("land log "+path, err.Error())
		} else {
			candidates = append(candidates, mqLandedCandidate{"land log " + path, sha})
		}
	} else {
		reject("land log", "rig path unknown")
	}

	tip, err := lg.FetchTargetTip("origin", target)
	if err != nil {
		reject("target "+target, err.Error())
		return "", fmt.Errorf("no landed sha verified (%s)", strings.Join(reasons, "; "))
	}
	for _, c := range candidates {
		full, err := lg.CommitOnTip(c.sha, tip)
		if err != nil {
			reject(c.source+" "+c.sha, err.Error())
			continue
		}
		mqPostMergeLogf("MR %s (no submitted head): landing verified by %s: %s is on %s", mr.ID, c.source, full, target)
		return full, nil
	}

	source := strings.TrimSpace(mr.IssueID)
	if source == "" {
		reject("git log --grep", "MR names no source bead")
	} else if sha, err := lg.IssueCommitOnTip(tip, source); err != nil {
		reject("git log --grep "+source, err.Error())
	} else if sha == "" {
		reject("git log --grep "+source, "no commit on "+target+" names it")
	} else if full, err := lg.CommitOnTip(sha, tip); err != nil {
		reject("git log --grep "+source+" "+sha, err.Error())
	} else {
		mqPostMergeLogf("MR %s (no submitted head): landing verified by git log --grep %s: %s is on %s", mr.ID, source, full, target)
		return full, nil
	}
	return "", fmt.Errorf("no landed sha verified (%s)", strings.Join(reasons, "; "))
}
