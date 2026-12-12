package checkpoint

import (
	"fmt"
	"regexp"
	"strings"
)

// AutoSquashResult reports what SquashAutoCheckpoints did.
type AutoSquashResult struct {
	// Squashed is true when the branch was rewritten.
	Squashed bool
	// OldHead and NewHead are the branch tips before and after.
	OldHead, NewHead string
	// Base is the commit the squashed range starts after.
	Base string
	// Folded lists the auto-checkpoint commits that were folded away.
	Folded []string
	// Kept lists the other commits in the range, newest first.
	Kept []string
	// SkipReason explains why a range with auto-checkpoints was left alone.
	SkipReason string
}

// wipSubject mirrors the push gates' test for a WIP subject (kasb
// wip-commit-check). A kept commit that matches it blocks the squash, so the
// gate still sees and refuses it instead of finding it buried in a body.
var wipSubject = regexp.MustCompile(`(?i)(?:^wip\s*:|wip:\s*checkpoint)`)

// trailerLine matches a git trailer such as "Signed-off-by: A <a@b>".
var trailerLine = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]*: `)

// IsAutoCheckpointMessage reports whether a full commit message is exactly
// the one checkpoint_dog writes. A person's "WIP: ..." commit never matches,
// so the push gates still refuse it.
func IsAutoCheckpointMessage(message string) bool {
	return strings.TrimSpace(message) == WIPCommitPrefix
}

// SquashAutoCheckpoints folds the daemon's auto-checkpoint commits in
// base..HEAD into one commit so a push gate that refuses WIP subjects
// (kasb wip-commit-check, hq-m6r1tm) accepts the branch.
//
// base must be an ancestor of HEAD; callers pass the newest commit that is
// already published (the remote branch tip) or the merge-base with the
// target, so published history is never rewritten and no force push is
// needed.
//
// It changes nothing when the range has no auto-checkpoint commit, when
// anything is staged (the squash would absorb it), or on any failure, in
// which case HEAD is restored. The resulting commit has the same tree as the
// old HEAD. Its message, author and date are those of the newest commit that
// is not an auto-checkpoint, with the subjects of older such commits listed
// below; when every commit was an auto-checkpoint, fallbackMessage is used.
func SquashAutoCheckpoints(workDir, base, fallbackMessage string) (AutoSquashResult, error) {
	var res AutoSquashResult
	head, err := gitOutput(workDir, "rev-parse", "HEAD")
	if err != nil {
		return res, fmt.Errorf("resolving HEAD: %w", err)
	}
	res.OldHead, res.NewHead = head, head
	base, err = gitOutput(workDir, "rev-parse", "--verify", base+"^{commit}")
	if err != nil {
		return res, fmt.Errorf("resolving base: %w", err)
	}
	res.Base = base
	if _, err := gitOutput(workDir, "merge-base", "--is-ancestor", base, head); err != nil {
		return res, fmt.Errorf("base %s is not an ancestor of HEAD", short(base))
	}

	// %x00 separates fields, %x01 separates commits: full messages may
	// contain newlines.
	logOut, err := gitOutput(workDir, "log", "--format=%H%x00%B%x01", base+"..HEAD")
	if err != nil {
		return res, fmt.Errorf("listing commits: %w", err)
	}
	type commit struct{ sha, message string }
	var commits []commit // newest first
	for _, rec := range strings.Split(logOut, "\x01") {
		rec = strings.TrimLeft(rec, "\n")
		if rec == "" {
			continue
		}
		parts := strings.SplitN(rec, "\x00", 2)
		if len(parts) != 2 {
			return res, fmt.Errorf("unexpected git log record %q", rec)
		}
		commits = append(commits, commit{sha: parts[0], message: parts[1]})
	}
	var newestKept *commit
	var olderKeptSubjects []string
	for i := range commits {
		c := &commits[i]
		if IsAutoCheckpointMessage(c.message) {
			res.Folded = append(res.Folded, c.sha)
			continue
		}
		res.Kept = append(res.Kept, c.sha)
		if newestKept == nil {
			newestKept = c
		} else {
			olderKeptSubjects = append(olderKeptSubjects, strings.SplitN(strings.TrimSpace(c.message), "\n", 2)[0])
		}
	}
	if len(res.Folded) == 0 {
		return res, nil
	}
	for i := range commits {
		c := commits[i]
		if IsAutoCheckpointMessage(c.message) {
			continue
		}
		if subject := strings.SplitN(strings.TrimSpace(c.message), "\n", 2)[0]; wipSubject.MatchString(strings.TrimSpace(subject)) {
			res.SkipReason = fmt.Sprintf("commit %s has a WIP subject (%q); squash it by hand", short(c.sha), subject)
			return res, nil
		}
	}
	if _, err := gitOutput(workDir, "diff", "--cached", "--quiet"); err != nil {
		res.SkipReason = "staged changes present; a squash would absorb them"
		return res, nil
	}
	headTree, err := gitOutput(workDir, "rev-parse", "HEAD^{tree}")
	if err != nil {
		return res, fmt.Errorf("resolving HEAD tree: %w", err)
	}

	message := strings.TrimSpace(fallbackMessage)
	if message == "" {
		message = "Squash auto-checkpoint commits"
	}
	commitArgs := []string{"commit", "--no-verify", "--allow-empty"}
	if newestKept != nil {
		message = strings.TrimRight(newestKept.message, "\n")
		if len(olderKeptSubjects) > 0 {
			// Oldest first, as they were written.
			for i, j := 0, len(olderKeptSubjects)-1; i < j; i, j = i+1, j-1 {
				olderKeptSubjects[i], olderKeptSubjects[j] = olderKeptSubjects[j], olderKeptSubjects[i]
			}
			message = insertBeforeTrailers(message, "Also includes:\n- "+strings.Join(olderKeptSubjects, "\n- "))
		}
		// Keep the author and author date of the real commit. (git refuses
		// --message together with --reuse-message, so pass them explicitly.)
		author, err := gitOutput(workDir, "log", "-1", "--format=%an <%ae>%x00%aI", newestKept.sha)
		if err != nil {
			return res, fmt.Errorf("reading author of %s: %w", short(newestKept.sha), err)
		}
		who := strings.SplitN(author, "\x00", 2)
		if len(who) != 2 {
			return res, fmt.Errorf("unexpected author record for %s", short(newestKept.sha))
		}
		commitArgs = append(commitArgs, "--author="+who[0], "--date="+who[1], "--message="+message)
	} else {
		commitArgs = append(commitArgs, "--message="+message)
	}

	restore := func(cause error) (AutoSquashResult, error) {
		if _, rerr := gitOutput(workDir, "reset", "--soft", head); rerr != nil {
			return res, fmt.Errorf("%v; restoring HEAD to %s also failed: %w", cause, short(head), rerr)
		}
		res.NewHead = head
		return res, cause
	}
	// Soft reset keeps the index at HEAD's tree (nothing else was staged),
	// so the new commit has exactly that tree. --no-verify: the content
	// already passed the commit hooks commit by commit.
	if _, err := gitOutput(workDir, "reset", "--soft", base); err != nil {
		return restore(fmt.Errorf("soft reset: %w", err))
	}
	if _, err := gitOutput(workDir, commitArgs...); err != nil {
		return restore(fmt.Errorf("squash commit: %w", err))
	}
	newHead, err := gitOutput(workDir, "rev-parse", "HEAD")
	if err != nil {
		return restore(fmt.Errorf("resolving new HEAD: %w", err))
	}
	newTree, err := gitOutput(workDir, "rev-parse", "HEAD^{tree}")
	if err != nil || newTree != headTree {
		return restore(fmt.Errorf("squashed tree %s differs from original %s", short(newTree), short(headTree)))
	}
	res.Squashed, res.NewHead = true, newHead
	return res, nil
}

// insertBeforeTrailers adds a paragraph to a commit message, keeping a
// trailing trailer block (Signed-off-by:, Co-authored-by:, ...) last.
func insertBeforeTrailers(message, paragraph string) string {
	paras := strings.Split(message, "\n\n")
	last := paras[len(paras)-1]
	isTrailers := len(paras) > 1
	for _, line := range strings.Split(last, "\n") {
		if !trailerLine.MatchString(line) {
			isTrailers = false
			break
		}
	}
	if !isTrailers {
		return message + "\n\n" + paragraph
	}
	return strings.Join(paras[:len(paras)-1], "\n\n") + "\n\n" + paragraph + "\n\n" + last
}

func short(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}
