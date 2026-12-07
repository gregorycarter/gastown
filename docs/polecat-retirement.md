# Completed polecat sandboxes

A directory is not an execution slot. Pending merge requests and recovery work
retain their original checkouts; completed, merged work does not need one.

Each daemon heartbeat runs `gt polecat retire --all --limit 2 --json`, before
pressure-gated dispatch. Parked/docked rigs are included: parking prevents new
execution, not reclamation of demonstrably completed work. No rig is unpaused
and no session is started. A backlog may take more
than one heartbeat to drain. The same guarded operation can be inspected or run:

```sh
gt polecat retire hisn --dry-run --limit 30 --json
gt polecat retire hisn --limit 30 --json
```

Retirement requires a dormant completed/idle identity, no hook or nonterminal
assignment (including blocked work), no pending MR or startup reservation, a
terminal source bead, and clean Git state without branch-local stashes. The
branch must be represented on the rig's default target by ancestry or rebased
patch equivalence, or (hq-0fjoiu) HEAD must be exactly the live tip of the
worker's branch on origin (checked with ls-remote, not a tracking ref). The
source must be terminal, or released (open and unassigned), or re-slung to a
different polecat; the receipt records `preserved_by`, `remote_branch`, `head`
and `source_disposition`, so pushed work can be recovered from origin. Whenever the
work survives only on origin, retirement also leaves one comment on the source
(deduplicated per source, branch and head) naming `origin/<branch> @<head>`, so
the next worker resumes it instead of redoing the work; a closed source is
also flagged "closed but HEAD is not on <target>; check the landing". Work that
is neither on the target nor pushed at HEAD keeps the refusal "commits not
represented on <target>". Unknown database/session/Git state keeps the
directory. Empty leftover directories use the same lifecycle checks.

`agent_state=working` is accepted as done only when its hook bead resolves and
is terminal (a polecat that never ran `gt done`); an empty or unreadable hook
still refuses. The `target_clean_counter` file gt writes beside the checkout
(`polecat.target_clean_policy`) is a recognised sibling and is removed with the
parent; any other sibling retains the worker.

## Idle session cap (`polecat.max_idle_clean`)

An idle polecat whose session is still running cannot be retired. The town
setting `polecat.max_idle_clean` caps how many idle, clean workers per rig may
keep a live session. It is off by default (unset or negative); set e.g. 3 to
enable it, 0 keeps none. A worker counts only when its agent_state is done or
idle (never a stale working state), every retirement check passes except the
live session, and no process other than the session's own agent stack (pane,
shells, agent binary) runs in the sandbox, nor an async preflight. Idleness is
measured with tmux: the agent is at its idle prompt with no busy indicator,
and the window has produced no output for 10 minutes (`#{window_activity}`;
`#{session_activity}` never moves for detached agent sessions). When a rig has
more than the cap, the same `gt polecat retire` sweep takes the excess workers
idle longest, re-checks everything (idleness included) under the assignment
and lifecycle locks, stops the session (`gt session stop` path) and retires
them through the normal path. `--dry-run` reports them as eligible without
stopping anything. The sweep's `--limit` counts these retirements too.

Startup, reuse and retirement share a per-worker filesystem lock. Retirement
also holds the assignment lock and repeats its checks before mutation. It does
not kill sessions or run wisp GC, reaper, compact, or product-bead deletion.

Before removing a Git worktree, its `.delivery` evidence and an identity/merge
receipt are preserved under `<rig>/.runtime/polecat-retirements/<worker>/<time>/`.
When that archive is on another filesystem (the rename fails with EXDEV), the
evidence is copied with modes and modification times, the copy is verified
entry by entry (types, sizes, link targets), and only then is the worktree
removed. A failed copy or verify removes the partial copy and keeps the worktree.
The disposable checkout, CodeGraph index and ignored build caches are removed.
The agent identity and history, product/MR beads and Git branch refs survive.
Recognized sibling `.cache/polecat-deps` dependency caches are retired under the
same worker locks after checking layout, ownership, filesystem and open files.
Read-only cache directories are made removable without following symlinks.
Unexpected siblings or uncertain cache ownership retain the checkout and cache.
Only an empty parent is removed; unexpected files are retained for inspection.
No recursive deletion fallback is used if Git worktree removal fails.

Receipts record physical filesystem free bytes before and after retirement and
their signed delta. This is an observation of shared host space, not a sum of
logical file sizes or a claim that concurrent writes did not happen. The existing
two-retirement/two-minute daemon budget remains unchanged.

Allocation also considers safe `done` workers for reuse, using the canonical
work-preservation check. This avoids new-directory growth if dispatch reaches a
completed worker before the next retirement pass. Worker and directory limits
are unchanged.
