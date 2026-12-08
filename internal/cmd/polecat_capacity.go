package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/config"
	"github.com/steveyegge/gastown/internal/polecat"
	"github.com/steveyegge/gastown/internal/scheduler/capacity"
	"github.com/steveyegge/gastown/internal/session"
	"github.com/steveyegge/gastown/internal/tmux"
	"github.com/steveyegge/gastown/internal/wisp"
)

const polecatAdmissionReservationTTL = 30 * time.Minute

// polecatAdmissionDeadPIDGrace bounds how long a reservation whose dispatch
// process is already dead may hold a slot (hq-5qfnoa). A dispatch killed by the
// daemon's 5 m timeout is SIGKILLed, so its deferred Release never runs and the
// reservation would otherwise linger the full 30 m TTL, starving capacity. The
// grace is the handoff window: long enough that a just-spawned polecat has
// reparented and registered as a working session, so reaping never frees a slot
// out from under a registering polecat. A genuinely live admitter is never
// reaped on age at all.
const polecatAdmissionDeadPIDGrace = 2 * time.Minute

var acquirePolecatAdmissionFn = acquirePolecatAdmission

type polecatCapacitySnapshot struct {
	Max             int `json:"max"`
	Working         int `json:"working"`
	RecoveryBlocked int `json:"recovery_blocked"`
	ReusableIdle    int `json:"reusable_idle"`
	PendingMR       int `json:"pending_mr"`
	Reservations    int `json:"reservations"`
	Free            int `json:"free"`
	ActiveSessions  int `json:"active_sessions"`
	// PendingMRByRig counts, per rig, polecats whose active_mr is
	// lander-eligible: open, with no staging-hold, needs-* or landed-unproven
	// label (hq-6mwqq0). This is the scheduler's WIP-cap input. An MR whose
	// status cannot be read counts here, as it did before the change.
	PendingMRByRig map[string]int `json:"pending_mr_by_rig,omitempty"`
	// OpenMRByRig counts, per rig, polecats whose active_mr is not closed,
	// held MRs included. It feeds the WIP backstop (max_open_mrs).
	OpenMRByRig  map[string]int `json:"open_mr_by_rig,omitempty"`
	capacityUsed int
	// idleByRig names, per rig, the polecats this snapshot classified as not
	// using a slot (pending MR, reusable idle, non-counting recovery). The
	// explicit per-rig cap skips their live sessions so it cannot disagree
	// with the town count (rust, 2 Dec 2026: done with an open MR, its
	// session still alive, rig cap 7/7 while status showed 1 free).
	idleByRig map[string]map[string]bool
}

func (s *polecatCapacitySnapshot) markIdle(rigName, polecatName string) {
	if s.idleByRig == nil {
		s.idleByRig = make(map[string]map[string]bool)
	}
	if s.idleByRig[rigName] == nil {
		s.idleByRig[rigName] = make(map[string]bool)
	}
	s.idleByRig[rigName][polecatName] = true
}

// wipRigs returns every rig that has a pending or open MR, sorted.
func (s polecatCapacitySnapshot) wipRigs() []string {
	seen := map[string]bool{}
	for rig := range s.PendingMRByRig {
		seen[rig] = true
	}
	for rig := range s.OpenMRByRig {
		seen[rig] = true
	}
	rigs := make([]string, 0, len(seen))
	for rig := range seen {
		rigs = append(rigs, rig)
	}
	sort.Strings(rigs)
	return rigs
}

func (s polecatCapacitySnapshot) occupied() int {
	return s.capacityUsed + s.Reservations
}

func (s *polecatCapacitySnapshot) addWorking() {
	s.Working++
	s.capacityUsed++
}

func (s *polecatCapacitySnapshot) addRecoveryBlocked(countsTowardCapacity bool) {
	s.RecoveryBlocked++
	if countsTowardCapacity {
		s.capacityUsed++
	}
}

func (s *polecatCapacitySnapshot) addReusableIdle() {
	s.ReusableIdle++
}

func (s *polecatCapacitySnapshot) addPendingMR() {
	s.PendingMR++
}

func (s *polecatCapacitySnapshot) addRigPendingMR(rigName string) {
	if s.PendingMRByRig == nil {
		s.PendingMRByRig = make(map[string]int)
	}
	s.PendingMRByRig[rigName]++
}

func (s *polecatCapacitySnapshot) addRigOpenMR(rigName string) {
	if s.OpenMRByRig == nil {
		s.OpenMRByRig = make(map[string]int)
	}
	s.OpenMRByRig[rigName]++
}

// activeMRWIPClass is how one polecat's active_mr counts toward the WIP cap.
type activeMRWIPClass int

const (
	activeMRLanderEligible activeMRWIPClass = iota // counts toward the cap and the backstop
	activeMRHeld                                   // counts toward the backstop only
	activeMRTerminal                               // counts toward neither
)

// classifyActiveMR decides how an MR counts toward the WIP cap (hq-6mwqq0).
// A nil MR (status unreadable) or a blank status is lander-eligible, so a
// lookup failure never loosens the cap. in_progress is an MR the lander has
// claimed, so it stays eligible too.
func classifyActiveMR(mr *beads.Issue) activeMRWIPClass {
	if mr == nil {
		return activeMRLanderEligible
	}
	switch strings.ToLower(strings.TrimSpace(mr.Status)) {
	case "closed", "tombstone":
		return activeMRTerminal
	case "open", "in_progress", "":
	default:
		return activeMRHeld
	}
	for _, label := range mr.Labels {
		if label == "staging-hold" || label == "landed-unproven" || strings.HasPrefix(label, "needs-") {
			return activeMRHeld
		}
	}
	return activeMRLanderEligible
}

// activeMRLookup is what one rig's MR lookup established: Found holds MRs
// read; Missing holds MRs bd confirmed do not exist (closed MR wisps are
// purged soon after closing). Any other ID is unread.
type activeMRLookup struct {
	Found   map[string]*beads.Issue
	Missing map[string]bool
}

// confirmedMissingMRs returns the IDs a successful lookup confirmed missing,
// for the slot classification. Unread or errored IDs are never in it. When
// every looked-up active_mr of the rig came back missing and there are at
// least two, that is treated as a lookup or routing problem and nothing is
// returned (hq-plvxni), so the slots are counted exactly as before.
func confirmedMissingMRs(lookupIDs []string, lookup activeMRLookup) map[string]bool {
	if len(lookup.Missing) == 0 {
		return nil
	}
	missing := 0
	for _, id := range lookupIDs {
		if lookup.Missing[id] {
			missing++
		}
	}
	if missing >= 2 && missing == len(lookupIDs) {
		return nil
	}
	out := make(map[string]bool, missing)
	for _, id := range lookupIDs {
		if lookup.Missing[id] {
			out[id] = true
		}
	}
	return out
}

// countRigActiveMRs adds a rig's polecat MRs to the snapshot by class.
// Confirmed-missing MRs count nowhere; unread ones count as lander-eligible.
func (s *polecatCapacitySnapshot) countRigActiveMRs(rigName string, activeMRs []string, lookup activeMRLookup) {
	for _, id := range activeMRs {
		if lookup.Missing[id] {
			continue
		}
		switch classifyActiveMR(lookup.Found[id]) {
		case activeMRLanderEligible:
			s.addRigPendingMR(rigName)
			s.addRigOpenMR(rigName)
		case activeMRHeld:
			s.addRigOpenMR(rigName)
		}
	}
}

// queryActiveMRsFn runs one read-only SQL query in the rig's database and
// returns its raw JSON rows. Injected for tests.
var queryActiveMRsFn = func(b *beads.Beads, query string) ([]byte, error) {
	return b.Run("sql", "--json", query)
}

// sqlSafeMRID admits only plain bead IDs into the lookup query. active_mr is
// agent-written text, so anything else (quotes, backslashes, semicolons,
// spaces) is never interpolated into SQL; such an ID stays unread and counts
// as before.
var sqlSafeMRID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// activeMRSQL selects id, status and labels for ids from both the wisps
// table (MRs are wisps) and the issues table. Callers pass only IDs that
// match sqlSafeMRID.
func activeMRSQL(ids []string) string {
	quoted := make([]string, len(ids))
	for i, id := range ids {
		quoted[i] = "'" + id + "'"
	}
	in := strings.Join(quoted, ",")
	return "SELECT w.id, w.status, GROUP_CONCAT(l.label) AS labels_csv FROM wisps w " +
		"LEFT JOIN wisp_labels l ON w.id = l.issue_id WHERE w.id IN (" + in + ") GROUP BY w.id, w.status " +
		"UNION ALL SELECT i.id, i.status, GROUP_CONCAT(l.label) AS labels_csv FROM issues i " +
		"LEFT JOIN labels l ON i.id = l.issue_id WHERE i.id IN (" + in + ") GROUP BY i.id, i.status"
}

// lookupActiveMRs reads a rig's MRs in one SQL query against the rig's own
// database (hq-6mwqq0). Only a successful query is evidence: an ID it does
// not return is confirmed missing (closed MR wisps are purged soon after
// closing). Any error (timeout, "database not found", bad output) leaves
// every ID unread, so the cap counts them as before. IDs that route to another
// database (onRigDB false) are never looked up here and stay unread.
func lookupActiveMRs(b *beads.Beads, ids []string, onRigDB func(id string) bool) activeMRLookup {
	lookup := activeMRLookup{Found: map[string]*beads.Issue{}, Missing: map[string]bool{}}
	var local []string
	for _, id := range ids {
		if sqlSafeMRID.MatchString(id) && (onRigDB == nil || onRigDB(id)) {
			local = append(local, id)
		}
	}
	if len(local) == 0 {
		return lookup
	}
	out, err := queryActiveMRsFn(b, activeMRSQL(local))
	if err != nil {
		return lookup
	}
	var rows []struct {
		ID        string  `json:"id"`
		Status    string  `json:"status"`
		LabelsCSV *string `json:"labels_csv"`
	}
	// Only a JSON array is evidence; empty output, null or an error object is not.
	trimmed := strings.TrimSpace(string(out))
	if !strings.HasPrefix(trimmed, "[") || json.Unmarshal([]byte(trimmed), &rows) != nil {
		return lookup
	}
	for _, row := range rows {
		issue := &beads.Issue{ID: row.ID, Status: row.Status}
		if row.LabelsCSV != nil && *row.LabelsCSV != "" {
			issue.Labels = strings.Split(*row.LabelsCSV, ",")
		}
		lookup.Found[row.ID] = issue
	}
	for _, id := range local {
		if _, ok := lookup.Found[id]; !ok {
			lookup.Missing[id] = true
		}
	}
	return lookup
}

// mrOnRigDB reports whether id routes to the rig's own beads database, the
// only database lookupActiveMRs queries. An ID whose route cannot be resolved
// (no prefix, no route, routes unreadable) is not looked up, so it stays
// unread and counts as before.
func mrOnRigDB(townRoot, rigPath string) func(id string) bool {
	rigDir := filepath.Clean(beads.ResolveBeadsDir(rigPath))
	byPrefix := map[string]bool{}
	return func(id string) bool {
		prefix := beads.ExtractPrefix(id)
		if prefix == "" {
			return false
		}
		if onRig, ok := byPrefix[prefix]; ok {
			return onRig
		}
		onRig := false
		if target := beads.GetRigPathForPrefix(townRoot, prefix); target != "" {
			onRig = filepath.Clean(beads.ResolveBeadsDir(target)) == rigDir
		}
		byPrefix[prefix] = onRig
		return onRig
	}
}

type polecatAdmissionReservation struct {
	ID        string    `json:"id"`
	PID       int       `json:"pid"`
	Rig       string    `json:"rig,omitempty"`
	Bead      string    `json:"bead,omitempty"`
	Operation string    `json:"operation"`
	CreatedAt time.Time `json:"created_at"`
}

type polecatAdmissionHandle struct {
	townRoot string
	id       string
	path     string
	disabled bool
}

func (h *polecatAdmissionHandle) Release() {
	if h == nil || h.disabled || h.path == "" {
		return
	}
	_ = os.Remove(h.path)
}

type polecatCapacityAdmissionError struct {
	Snapshot polecatCapacitySnapshot
	Rig      string
	Bead     string
	Reason   string
}

func (e *polecatCapacityAdmissionError) Error() string {
	if e == nil {
		return "polecat admission denied"
	}
	if e.Snapshot.Max <= 0 {
		return fmt.Sprintf("polecat admission denied: %s", e.Reason)
	}
	return fmt.Sprintf(
		"polecat admission denied: %s (max=%d occupied=%d working=%d recovery_blocked=%d reservations=%d reusable_idle=%d pending_mr=%d free=%d). Resolve recovery-needed polecats or raise scheduler.max_polecats; inspect with `gt scheduler status --json` or `gt polecat list --all --json`",
		e.Reason,
		e.Snapshot.Max,
		e.Snapshot.occupied(),
		e.Snapshot.Working,
		e.Snapshot.RecoveryBlocked,
		e.Snapshot.Reservations,
		e.Snapshot.ReusableIdle,
		e.Snapshot.PendingMR,
		e.Snapshot.Free,
	)
}

func acquirePolecatAdmission(townRoot, rigName, beadID, operation string) (*polecatAdmissionHandle, polecatCapacitySnapshot, error) {
	max, err := configuredSchedulerMaxPolecats(townRoot)
	if err != nil {
		return nil, polecatCapacitySnapshot{}, err
	}
	rigMax, err := configuredRigAdmissionMax(townRoot, rigName)
	if err != nil {
		return nil, polecatCapacitySnapshot{}, err
	}
	if max <= 0 && rigMax <= 0 {
		return &polecatAdmissionHandle{disabled: true}, polecatCapacitySnapshot{Max: max, ActiveSessions: countActivePolecats()}, nil
	}

	lock, err := acquirePolecatAdmissionLock(townRoot)
	if err != nil {
		return nil, polecatCapacitySnapshot{}, err
	}
	defer func() { _ = lock.Unlock() }()

	if err := cleanupStalePolecatAdmissionReservations(townRoot, time.Now()); err != nil {
		return nil, polecatCapacitySnapshot{}, err
	}

	// Admission only needs slot counts: never wait on MR lookups while
	// holding the town admission lock (hq-6mwqq0 review).
	snapshot, err := buildPolecatCapacitySnapshot(townRoot, false)
	if err != nil {
		return nil, polecatCapacitySnapshot{}, err
	}
	if max > 0 && snapshot.Free <= 0 {
		return nil, snapshot, &polecatCapacityAdmissionError{
			Snapshot: snapshot,
			Rig:      rigName,
			Bead:     beadID,
			Reason:   "configured scheduler.max_polecats capacity is full",
		}
	}
	// Explicit local per-rig limits share the town reservation lock. A town
	// cap increase must never increase Hisn's independently configured cap.
	if rigMax > 0 {
		used, err := occupiedRigAdmissionSlots(townRoot, rigName, snapshot.idleByRig[rigName])
		if err != nil {
			return nil, snapshot, err
		}
		if used >= rigMax {
			return nil, snapshot, &polecatCapacityAdmissionError{Snapshot: snapshot, Rig: rigName, Bead: beadID, Reason: fmt.Sprintf("rig %s max_polecats capacity is full (%d/%d)", rigName, used, rigMax)}
		}
	}

	reservation, path, err := writePolecatAdmissionReservation(townRoot, rigName, beadID, operation)
	if err != nil {
		return nil, snapshot, err
	}
	snapshot.Reservations++
	if max > 0 {
		snapshot.Free--
	}
	return &polecatAdmissionHandle{townRoot: townRoot, id: reservation.ID, path: path}, snapshot, nil
}

// Only explicitly configured local caps change admission. Missing config
// keeps existing behavior for other rigs; malformed/blocked limits fail shut.
func configuredRigAdmissionMax(townRoot, rigName string) (int, error) {
	if rigName == "" {
		return 0, nil
	}
	if filepath.Base(rigName) != rigName || rigName == "." || rigName == ".." {
		return 0, fmt.Errorf("invalid rig name")
	}
	data, err := os.ReadFile(wisp.NewConfig(townRoot, rigName).ConfigPath())
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var cfg wisp.ConfigFile
	if err := json.Unmarshal(data, &cfg); err != nil {
		return 0, fmt.Errorf("invalid rig admission config: %w", err)
	}
	if cfg.Rig != rigName {
		return 0, fmt.Errorf("rig admission config identity mismatch")
	}
	for _, key := range cfg.Blocked {
		if key == "max_polecats" {
			return 0, fmt.Errorf("rig max_polecats is explicitly blocked")
		}
	}
	value, ok := cfg.Values["max_polecats"]
	if !ok {
		return 0, nil
	}
	number, ok := value.(float64)
	if !ok || number < 1 || number != float64(int(number)) {
		return 0, fmt.Errorf("explicit rig max_polecats must be a positive integer")
	}
	return int(number), nil
}

// occupiedRigAdmissionSlots counts the rig's live polecat sessions plus its
// reservations. A session whose polecat the town snapshot classified as not
// using a slot (idle) is skipped; every other session counts, including one
// with no polecat directory or one the snapshot never saw (town cap off).
func occupiedRigAdmissionSlots(townRoot, rigName string, idle map[string]bool) (int, error) {
	registry, err := session.BuildPrefixRegistryFromFile(filepath.Join(townRoot, "mayor", "rigs.json"))
	if err != nil {
		return 0, err
	}
	if registry.RigForPrefix(registry.PrefixForRig(rigName)) != rigName {
		return 0, fmt.Errorf("rig admission prefix mapping unavailable")
	}
	names, err := tmux.NewTmux().ListSessions()
	if err != nil {
		return 0, err
	}
	used := 0
	for _, name := range names {
		identity, err := session.ParseSessionNameWithRegistry(name, registry)
		if err == nil && identity.Role == session.RolePolecat && identity.Rig == rigName && !idle[identity.Name] {
			used++
		}
	}
	reservations, err := readPolecatAdmissionReservations(townRoot)
	if err != nil {
		return 0, err
	}
	for _, reservation := range reservations {
		if reservation.Rig == rigName {
			used++
		}
	}
	return used, nil
}

func configuredSchedulerMaxPolecats(townRoot string) (int, error) {
	settings, err := config.LoadOrCreateTownSettings(config.TownSettingsPath(townRoot))
	if err != nil {
		return 0, fmt.Errorf("loading town settings for polecat admission: %w", err)
	}
	schedulerCfg := settings.Scheduler
	if schedulerCfg == nil {
		schedulerCfg = capacity.DefaultSchedulerConfig()
	}
	return schedulerCfg.GetMaxPolecats(), nil
}

// listAgentBeadsFn lists the town agent beads for the capacity snapshot.
// Injected for tests.
var listAgentBeadsFn = func(b *beads.Beads) (map[string]*beads.Issue, error) {
	return b.ListAgentBeads()
}

func polecatCapacitySnapshotForTown(townRoot string) (polecatCapacitySnapshot, error) {
	max, err := configuredSchedulerMaxPolecats(townRoot)
	if err != nil {
		return polecatCapacitySnapshot{}, err
	}
	if max > 0 {
		if err := cleanupStalePolecatAdmissionReservationsWithLock(townRoot, time.Now()); err != nil {
			return polecatCapacitySnapshot{}, err
		}
	}
	return polecatCapacitySnapshotForTownNoCleanup(townRoot)
}

// polecatCapacitySnapshotForTownNoCleanup is the full snapshot, including the
// per-rig WIP counts that need one MR lookup per rig with a WIP cap enabled.
func polecatCapacitySnapshotForTownNoCleanup(townRoot string) (polecatCapacitySnapshot, error) {
	return buildPolecatCapacitySnapshot(townRoot, true)
}

// buildPolecatCapacitySnapshot counts polecat slots. With classifyMRs it also
// fills PendingMRByRig/OpenMRByRig; without it those stay empty, for callers
// that only need slot counts.
func buildPolecatCapacitySnapshot(townRoot string, classifyMRs bool) (polecatCapacitySnapshot, error) {
	max, err := configuredSchedulerMaxPolecats(townRoot)
	if err != nil {
		return polecatCapacitySnapshot{}, err
	}
	snapshot := polecatCapacitySnapshot{Max: max, ActiveSessions: countActivePolecats()}
	if max <= 0 {
		return snapshot, nil
	}

	rigsConfigPath := filepath.Join(townRoot, "mayor", "rigs.json")
	rigsConfig, err := config.LoadRigsConfig(rigsConfigPath)
	if err != nil {
		return snapshot, fmt.Errorf("loading rigs config for polecat capacity: %w", err)
	}

	tmuxClient := tmux.NewTmux()
	sessionNames, err := tmuxClient.ListSessions()
	if err != nil {
		return snapshot, fmt.Errorf("listing tmux sessions for polecat capacity: %w", err)
	}
	sessions := newPolecatSessionSet(sessionNames)
	var schedulerCfg *capacity.SchedulerConfig
	if classifyMRs {
		// Unreadable config: no lookups, so every MR counts as before.
		schedulerCfg, _ = loadSchedulerConfig(townRoot)
	}
	var agents map[string]*beads.Issue
	for rigName := range rigsConfig.Rigs {
		rigPath := filepath.Join(townRoot, rigName)
		if _, err := os.Stat(rigPath); err != nil {
			if !os.IsNotExist(err) {
				return snapshot, fmt.Errorf("stat rig path for %s capacity: %w", rigName, err)
			}
			continue
		}
		polecatNames, err := listPolecatDirectoryNames(rigPath)
		if err != nil {
			return snapshot, fmt.Errorf("listing polecat dirs for %s capacity: %w", rigName, err)
		}
		if len(polecatNames) == 0 {
			continue
		}

		rigBeads := beads.New(rigPath)
		// Agent beads are town-owned: every rig client routes ListAgentBeads
		// to the same town database, so read them once per snapshot instead
		// of once per rig (hisn-4s8b.2).
		if agents == nil {
			agents, err = listAgentBeadsFn(rigBeads)
			if err != nil {
				return snapshot, fmt.Errorf("listing agent beads for %s capacity: %w", rigName, err)
			}
		}
		activeWork, err := listActivePolecatWorkByName(rigBeads, rigName)
		if err != nil {
			return snapshot, fmt.Errorf("listing active polecat work for %s capacity: %w", rigName, err)
		}
		prefix := beads.GetPrefixForRig(townRoot, rigName)
		var activeMRs, lookupIDs []string
		seenMR := map[string]bool{}
		fieldsByName := make(map[string]*beads.AgentFields, len(polecatNames))
		for _, name := range polecatNames {
			agentID := beads.PolecatBeadIDWithPrefix(prefix, rigName, name)
			fields := parsePolecatAgentFields(agents[agentID])
			fieldsByName[name] = fields
			if fields == nil {
				continue
			}
			if mr := strings.TrimSpace(fields.ActiveMR); mr != "" {
				activeMRs = append(activeMRs, mr)
				if !seenMR[mr] {
					seenMR[mr] = true
					lookupIDs = append(lookupIDs, mr)
				}
			}
		}
		var lookup activeMRLookup
		// hq-rosbhc: one deadline covers this rig's MR lookup and assessment.
		// A cancelled lookup leaves every MR unread (counted as before); a
		// cut-short assessment releases nothing.
		mrCtx, mrCancel := context.WithTimeout(context.Background(), listActiveMRAssessDeadline)
		// Only look MRs up where the rig's WIP cap is on; elsewhere every MR
		// counts as before (the status line shows the cap as off). The lookup
		// runs before the slots are classified so a confirmed-missing active_mr
		// frees its polecat's slot (hq-plvxni).
		if classifyMRs && len(lookupIDs) > 0 && schedulerCfg != nil && schedulerCfg.GetMaxPendingMRs(rigName) > 0 {
			lookup = lookupActiveMRs(rigBeads.WithContext(mrCtx), lookupIDs, mrOnRigDB(townRoot, rigPath))
			if mrCtx.Err() != nil {
				lookup = activeMRLookup{}
			}
		}
		// hq-0fjoiu: a terminal or confirmed-missing active_mr releases the
		// slot only when AssessActiveMR (the rule reuse, recovery and list
		// use) says so: source terminal, re-dispatched, re-slung or abandoned
		// with git safe. Counting every missing MR as released made capacity
		// report reusable idle polecats that the reuse gate then refused, so
		// sling allocated new directories instead. No lookup, no release.
		verdicts := map[string]listActiveMRVerdict{}
		if len(lookup.Found)+len(lookup.Missing) > 0 {
			// No git here: the reuse gate re-checks git live before any reuse.
			verdicts, _ = assessListActiveMRsBounded(mrCtx, func(ctx context.Context) listActiveMRAssessor {
				assessor := newListActiveMRAssessor(rigBeads.WithContext(ctx), townRoot, rigPath, rigName, false)
				assessor.lookup = func([]string) activeMRLookup { return lookup }
				return assessor
			}, rigPath, rigName, polecatNames, fieldsByName)
		}
		mrCancel()
		for _, name := range polecatNames {
			v := verdicts[name]
			applyAgentFieldsToCapacitySnapshotWithVerdict(&snapshot, rigName, name, fieldsByName[name], activeWork[name], sessions, v.Released, v.Blocker)
		}
		if !classifyMRs {
			continue
		}
		snapshot.countRigActiveMRs(rigName, activeMRs, lookup)
	}

	reservations, err := readPolecatAdmissionReservations(townRoot)
	if err != nil {
		return snapshot, err
	}
	snapshot.Reservations = len(reservations)
	if max > 0 {
		snapshot.Free = max - snapshot.occupied()
		if snapshot.Free < 0 {
			snapshot.Free = 0
		}
	}
	return snapshot, nil
}

func listPolecatDirectoryNames(rigPath string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(rigPath, "polecats"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() && !strings.HasPrefix(entry.Name(), ".") {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

// applyAgentFieldsToCapacitySnapshot counts the polecat's slot and returns its
// active_mr (or ""). The caller classifies MRs per rig in one batched lookup
// (countRigActiveMRs).
func applyAgentFieldsToCapacitySnapshot(snapshot *polecatCapacitySnapshot, rigName, polecatName string, fields *beads.AgentFields, activeWork *beads.Issue, sessions polecatSessionSet) string {
	return applyAgentFieldsToCapacitySnapshotWithMR(snapshot, rigName, polecatName, fields, activeWork, sessions, nil)
}

// applyAgentFieldsToCapacitySnapshotWithMR is applyAgentFieldsToCapacitySnapshot
// with the rig's confirmed-missing MRs (confirmedMissingMRs): a polecat whose
// active_mr is among them is classified as if it had none, so a clean idle
// polecat counts as reusable idle instead of pending_mr or recovery_blocked
// (hq-plvxni: thunder, then rust, on 5 Dec). Scheduling only: reuse re-decides
// under the polecat lock from live git state.
func applyAgentFieldsToCapacitySnapshotWithMR(snapshot *polecatCapacitySnapshot, rigName, polecatName string, fields *beads.AgentFields, activeWork *beads.Issue, sessions polecatSessionSet, missingMRs map[string]bool) string {
	missing := fields != nil && missingMRs[strings.TrimSpace(fields.ActiveMR)]
	return applyAgentFieldsToCapacitySnapshotWithVerdict(snapshot, rigName, polecatName, fields, activeWork, sessions, missing, "")
}

// applyAgentFieldsToCapacitySnapshotWithVerdict classifies the slot with the
// list path's active_mr verdict (assessListActiveMRs): released drops the
// hold, a non-empty blocker replaces "status=unknown".
func applyAgentFieldsToCapacitySnapshotWithVerdict(snapshot *polecatCapacitySnapshot, rigName, polecatName string, fields *beads.AgentFields, activeWork *beads.Issue, sessions polecatSessionSet, released bool, blocker string) string {
	item := buildPolecatInventoryItemWithMRBlocker(rigName, polecatName, fields, assessPolecatAssignedIssueWork(activeWork), sessions, released, blocker)
	before := snapshot.capacityUsed
	applyWorkstateDispositionToCapacitySnapshot(snapshot, item.State, item.Disposition)
	// Only a session the snapshot saw running and still judged non-counting is
	// idle. A polecat with no session yet (spawning, or about to be reused) is
	// never marked, so a session that starts after the snapshot's tmux listing
	// still counts in the rig cap's own, later listing.
	if snapshot.capacityUsed == before && item.SessionRunning {
		snapshot.markIdle(rigName, polecatName)
	}
	return item.ActiveMR
}

func applyWorkstateDispositionToCapacitySnapshot(snapshot *polecatCapacitySnapshot, state polecat.State, disposition polecat.WorkstateDisposition) {
	if disposition.ReuseStatus == "idle-pr-open" {
		snapshot.addPendingMR()
		return
	}
	if disposition.Reusable {
		snapshot.addReusableIdle()
		return
	}
	if disposition.NeedsRecovery {
		snapshot.addRecoveryBlocked(disposition.CountsTowardCapacity)
		return
	}
	if state == polecat.StateWorking || disposition.Verdict == polecat.WorkstateVerdictWorking {
		snapshot.addWorking()
		return
	}
	if disposition.CountsTowardCapacity {
		snapshot.addRecoveryBlocked(true)
	}
}

func acquirePolecatAdmissionLock(townRoot string) (*flock.Flock, error) {
	lockDir := filepath.Join(townRoot, ".runtime", "locks")
	if err := os.MkdirAll(lockDir, 0755); err != nil {
		return nil, fmt.Errorf("creating polecat admission lock dir: %w", err)
	}
	lock := flock.New(filepath.Join(lockDir, "polecat-admission.lock"))
	locked, err := lock.TryLock()
	if err != nil {
		return nil, fmt.Errorf("acquiring polecat admission lock: %w", err)
	}
	if !locked {
		return nil, fmt.Errorf("polecat admission is busy; retry shortly")
	}
	return lock, nil
}

func polecatAdmissionDir(townRoot string) string {
	return filepath.Join(townRoot, ".runtime", "polecat-admission")
}

func writePolecatAdmissionReservation(townRoot, rigName, beadID, operation string) (polecatAdmissionReservation, string, error) {
	dir := polecatAdmissionDir(townRoot)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return polecatAdmissionReservation{}, "", fmt.Errorf("creating polecat admission dir: %w", err)
	}
	now := time.Now().UTC()
	id := fmt.Sprintf("%d-%d", os.Getpid(), now.UnixNano())
	reservation := polecatAdmissionReservation{
		ID:        id,
		PID:       os.Getpid(),
		Rig:       rigName,
		Bead:      beadID,
		Operation: operation,
		CreatedAt: now,
	}
	path := filepath.Join(dir, id+".json")
	tmpPath := path + ".tmp"
	data, err := json.MarshalIndent(reservation, "", "  ")
	if err != nil {
		return polecatAdmissionReservation{}, "", err
	}
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return polecatAdmissionReservation{}, "", fmt.Errorf("writing polecat admission reservation: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return polecatAdmissionReservation{}, "", fmt.Errorf("publishing polecat admission reservation: %w", err)
	}
	return reservation, path, nil
}

func readPolecatAdmissionReservations(townRoot string) ([]polecatAdmissionReservation, error) {
	dir := polecatAdmissionDir(townRoot)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading polecat admission reservations: %w", err)
	}
	reservations := make([]polecatAdmissionReservation, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			_ = os.Remove(path)
			continue
		}
		var reservation polecatAdmissionReservation
		if err := json.Unmarshal(data, &reservation); err != nil {
			_ = os.Remove(path)
			continue
		}
		if reservation.ID == "" || reservation.PID <= 0 || reservation.CreatedAt.IsZero() || reservation.ID+".json" != entry.Name() {
			_ = os.Remove(path)
			continue
		}
		reservations = append(reservations, reservation)
	}
	return reservations, nil
}

func cleanupStalePolecatAdmissionReservations(townRoot string, now time.Time) error {
	dir := polecatAdmissionDir(townRoot)
	reservations, err := readPolecatAdmissionReservations(townRoot)
	if err != nil {
		return err
	}
	for _, reservation := range reservations {
		if reservation.PID <= 0 {
			continue
		}
		if processAlive(reservation.PID) {
			// A genuinely live admitter is in-flight; never reap it (reaping could
			// double-admit). The daemon's own 5 m dispatch timeout means a live
			// admitter cannot outlive its dispatch anyway.
			continue
		}
		// hq-5qfnoa: the dispatch is dead (SIGKILLed by the 5 m timeout, so its
		// deferred Release never ran). Reap the leaked reservation after the short
		// handoff grace rather than the old 30 m TTL, which starved capacity.
		if now.Sub(reservation.CreatedAt) < polecatAdmissionDeadPIDGrace {
			continue
		}
		_ = os.Remove(filepath.Join(dir, reservation.ID+".json"))
	}
	return nil
}

func cleanupStalePolecatAdmissionReservationsWithLock(townRoot string, now time.Time) error {
	lock, err := acquirePolecatAdmissionLock(townRoot)
	if err != nil {
		if strings.Contains(err.Error(), "admission is busy") {
			return nil
		}
		return err
	}
	defer func() { _ = lock.Unlock() }()
	return cleanupStalePolecatAdmissionReservations(townRoot, now)
}
