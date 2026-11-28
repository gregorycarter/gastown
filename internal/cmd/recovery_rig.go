package cmd

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Explicit opt-in. Do not reinterpret another rig's lifecycle or infer it from cwd.
type recoveryRigSpec struct{ Name, Prefix, Origin string }

func recoveryRig(name string) (recoveryRigSpec, error) {
	switch name {
	case "hisn":
		return recoveryRigSpec{name, "hisn", "https://github.com/gregorycarter/hisn-core"}, nil
	case "kasb_core":
		return recoveryRigSpec{name, "kasb", "https://github.com/gregorycarter/kasb-core"}, nil
	default:
		return recoveryRigSpec{}, fmt.Errorf("recovery is not enabled for rig %q", name)
	}
}

// recoveryName returns the explicitly named rig, or "" when none was given. It
// no longer defaults to a rig: dispatch enumerates recoverableRigs and passes
// each name explicitly, so an empty call fails safe (recoveryRig("") errors)
// instead of pointing recovery at the removed hisn checkout (hq-bcaobx).
func recoveryName(names []string) string {
	if len(names) == 0 {
		return ""
	}
	return names[0]
}

// recoverySpecRigs are the rigs that have a recovery spec. A rig is actually
// recoverable only if it is also unparked and its mayor/rig checkout exists
// (recoverableRigs); hisn keeps its spec for routing/tests but is skipped on a
// host where its checkout has been removed.
var recoverySpecRigs = []string{"hisn", "kasb_core"}

// recoverableRigs lists the rigs dispatch should run waiting-worker and
// dependency recovery for: those with a recovery spec, not parked/docked, and
// whose mayor/rig checkout still exists on disk. Running recovery with no rig
// used to default to hisn and fail every tick once hisn was removed, because bd
// ran with cmd.Dir set to the missing hisn/mayor/rig (hq-bcaobx).
func recoverableRigs(townRoot string) []string {
	var out []string
	for _, name := range recoverySpecRigs {
		if _, err := recoveryRig(name); err != nil {
			continue
		}
		if parked, _ := IsRigParkedOrDocked(townRoot, name); parked {
			continue
		}
		if _, err := os.Stat(filepath.Join(townRoot, name, "mayor", "rig")); err != nil {
			continue
		}
		out = append(out, name)
	}
	return out
}

func recoveryRigForSource(id string) (recoveryRigSpec, error) {
	for _, name := range recoverySpecRigs {
		spec, _ := recoveryRig(name)
		if strings.HasPrefix(id, spec.Prefix+"-") {
			return spec, nil
		}
	}
	return recoveryRigSpec{}, fmt.Errorf("unsupported recovery source %q", id)
}
func recoveryInstructions(r mqResumeRecord) string {
	if r.Rig == "kasb_core" && r.Kind == "same-mr-repair" {
		return fmt.Sprintf("Original worker %s/%s: repair source %s on SAME branch %s and MR %s. Required correction: %s. Inspect current main %s and rebase only if needed. Preserve all unrelated work, approval holds and running tests. Changed product patches require focused causal checks and one normal targeted preflight; reuse valid passed-file proof, never repeat unchanged tests or smokes. Push only this branch with an explicit expected-old-head lease, then gt mq resubmit-recovery kasb_core %s followed by gt done --pre-verified. Never create a replacement source, branch or MR or close the source before native acceptance.", r.Rig, r.Worker, r.Source, r.Branch, r.MR, r.RepairReason, r.Base, r.MR)
	}
	if r.Rig == "hisn" {
		return fmt.Sprintf("Original worker hisn/%s: recover source %s on %s; resolve/rebase onto %s, commit as Greg Carter <email@gregorycarter.net>, run and publish renewed exact-HEAD preflight, push only this worker branch with an explicit expected-old-head lease, run node tools/delivery/resubmit.mjs %s --apply, then gt done --pre-verified. Preserve this MR and source; do not create conflict/verifier tasks or close the source.", r.Worker, r.Source, r.Branch, r.Base, r.MR)
	}
	return fmt.Sprintf("Original worker %s/%s: recover source %s on %s; resolve/rebase onto %s. Preserve source and MR %s. Reuse the green receipt for an unchanged patch; if the product patch changes run targeted preflight once. Infrastructure-only changes use local infrastructure receipt checks, never product CI. Push only this branch with an explicit expected-old-head lease, then gt mq resubmit-recovery kasb_core %s followed by gt done --pre-verified to finish the SAME MR. Never create replacement work or close the source.", r.Rig, r.Worker, r.Source, r.Branch, r.Base, r.MR, r.MR)
}
