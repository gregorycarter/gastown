package git

import (
	"errors"
	"fmt"
	"os"
)

// ErrNotOwnWorktree: the directory is not the top level of its own git worktree.
var ErrNotOwnWorktree = errors.New("not a git worktree")

// EnsureOwnWorktree fails unless dir is itself the top level of a git worktree.
// A directory without its own .git makes git resolve UPWARD to whatever repository
// encloses it (for a polecat skeleton: the town repo), so every polecat git
// operation (status, branch, push, stash, removal) must check this first
// (kasb-5ds2w, 3 Dec 2026: four .git-less polecat dirs resolved to the town repo).
func EnsureOwnWorktree(dir string) error {
	dirInfo, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrNotOwnWorktree, dir, err)
	}
	top, ok := gitTopLevel(dir)
	if !ok {
		return fmt.Errorf("%w: %s (git finds no repository)", ErrNotOwnWorktree, dir)
	}
	// Same file, not same string: /tmp vs /private/tmp, APFS firmlinks and case.
	topInfo, err := os.Stat(top)
	if err != nil || !os.SameFile(dirInfo, topInfo) {
		return fmt.Errorf("%w: %s (git resolves upward to %s)", ErrNotOwnWorktree, dir, top)
	}
	return nil
}
