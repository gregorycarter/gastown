package polecat

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/flock"
)

// ErrPolecatLeased: this process has handed the polecat's lifecycle lock to a
// dispatch that has not started its session yet. Taking the same flock again
// from this process would block forever, so lifecycle operations fail closed.
var ErrPolecatLeased = errors.New("polecat is being dispatched by this process")

// ErrPolecatLockTimeout: another process held the polecat's lifecycle lock
// (usually a dispatch that has not started its session yet) for longer than
// polecatLockWait.
var ErrPolecatLockTimeout = errors.New("timed out waiting for polecat lifecycle lock")

// polecatLockWait bounds every wait for a polecat lifecycle lock; tests shorten it.
var (
	polecatLockWait                 = 2 * time.Minute
	polecatLockPoll                 = 250 * time.Millisecond
	polecatLockWaitOutput io.Writer = os.Stderr
)

// writePolecatLockHolder records who holds the lock, for waiters' messages.
// Advisory only: the flock is the lock.
func writePolecatLockHolder(lockPath, op string) {
	_ = os.WriteFile(lockPath, []byte(fmt.Sprintf("pid %d %s\n", os.Getpid(), op)), 0644)
}

func readPolecatLockHolder(lockPath string) string {
	data, err := os.ReadFile(lockPath)
	if holder := strings.TrimSpace(string(data)); err == nil && holder != "" {
		return holder
	}
	return "pid unknown"
}

func polecatLockWaitWhat(holder string) string {
	if strings.HasSuffix(holder, " dispatch") {
		return "dispatch lease"
	}
	return "lifecycle lock"
}

// ErrWorktreeUnavailable: the polecat worktree is missing or is not its own git
// worktree, so an agent started there would run git against an enclosing repo.
var ErrWorktreeUnavailable = errors.New("polecat worktree unavailable")

// NameLease is the per-polecat lifecycle lock (the one nuke, retire, reuse, add
// and session start take) held from name allocation or idle reuse until the
// dispatch has started the session (hq-mbtpd3). While it is held, no other
// process can retire, nuke or re-allocate the name: on 5 Dec the scheduler
// reused synth in the minute it was retired and started a session whose
// worktree no longer existed.
type NameLease struct {
	name string
	path string
	fl   *flock.Flock
	once sync.Once
}

// leasedLocks maps lock paths to the leases this process holds.
var leasedLocks sync.Map

func polecatLockPath(rigPath, name string) string {
	return filepath.Join(rigPath, ".runtime", "locks", fmt.Sprintf("polecat-%s.lock", name))
}

// leasePolecat takes the polecat's lifecycle lock for op and keeps it for the caller.
func (m *Manager) leasePolecat(name, op string) (*NameLease, error) {
	fl, err := m.lockPolecatFor(name, op)
	if err != nil {
		return nil, err
	}
	lease := &NameLease{name: name, path: polecatLockPath(m.rig.Path, name), fl: fl}
	leasedLocks.Store(lease.path, lease)
	return lease, nil
}

// Name returns the leased polecat name.
func (l *NameLease) Name() string {
	if l == nil {
		return ""
	}
	return l.name
}

// Release unlocks the lease. Safe to call more than once and on nil.
func (l *NameLease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		leasedLocks.Delete(l.path)
		_ = l.fl.Unlock()
	})
}

// covers reports whether l is a live lease for name in the rig at rigPath.
func (l *NameLease) covers(rigPath, name string) bool {
	if l == nil || l.name != name || l.path != polecatLockPath(rigPath, name) {
		return false
	}
	held, ok := leasedLocks.Load(l.path)
	return ok && held == l
}

func leasedInProcess(rigPath, name string) bool {
	_, ok := leasedLocks.Load(polecatLockPath(rigPath, name))
	return ok
}

// LifecycleLockBusy reports, without waiting, whether another holder has the
// polecat's lifecycle lock right now (a dispatch lease from name allocation or
// idle reuse until session start, a nuke, a session restart), and who. It
// never creates or removes anything but the lock file itself. hq-zh1j82:
// retire uses it to skip only the sandbox a dispatch is using instead of the
// whole rig while any startup reservation exists.
func (m *Manager) LifecycleLockBusy(name string) (string, bool) {
	if leasedInProcess(m.rig.Path, name) {
		return fmt.Sprintf("pid %d dispatch", os.Getpid()), true
	}
	lockPath := polecatLockPath(m.rig.Path, name)
	if _, err := os.Stat(lockPath); os.IsNotExist(err) {
		return "", false
	}
	fl := flock.New(lockPath)
	locked, err := fl.TryLock()
	if err != nil {
		return "lock state unreadable: " + err.Error(), true
	}
	if !locked {
		return readPolecatLockHolder(lockPath), true
	}
	_ = fl.Unlock()
	return "", false
}
