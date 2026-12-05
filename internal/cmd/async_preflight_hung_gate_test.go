package cmd

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/asyncpreflight"
)

// hq-n546dg: a run that hung twice (failed_hung) is environmental. The gate
// never sends it to its worker as a repair: no needs-repair, the MR stays as
// it is, one comment for the patrol, and it never lands.
func TestPreflightGateHungIsNotNeedsRepair(t *testing.T) {
	rig, mr, _, show, m := asyncGateFixture(t, asyncpreflight.StatusError)
	m.ReceiptStatus, m.Reason = asyncpreflight.ReceiptHung, "preflight hung: no log output and no CPU for 15m0s"
	if err := asyncpreflight.Save(asyncpreflight.ParseMRFields(mr.Description).RunPath, m); err != nil {
		t.Fatal(err)
	}
	blocked := false
	var comments []string
	deps := preflightGateDeps{
		show:    show,
		block:   func(id, reason string) error { blocked = true; return nil },
		comment: func(id, text string) error { comments = append(comments, id+": "+text); return nil },
		now:     time.Now,
	}
	res, applied, err := runPreflightGate(rig, mr.ID, "", true, deps)
	if err != nil || res.State != asyncpreflight.GateHung || res.Landable() || res.NeedsFix() {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if blocked || mr.Status != "open" || strings.Contains(strings.Join(mr.Labels, ","), "needs-repair") {
		t.Fatalf("a hung run was sent for repair: blocked=%v status=%s labels=%v", blocked, mr.Status, mr.Labels)
	}
	if !applied || len(comments) != 1 || !strings.Contains(comments[0], asyncpreflight.GateHungNote) || !strings.HasPrefix(comments[0], mr.ID+": ") {
		t.Fatalf("applied=%v comments=%q", applied, comments)
	}
	if _, err := os.Stat(asyncpreflight.HungNotedPath(res.Marker)); err != nil {
		t.Fatal("hung note not recorded")
	}
	// The lander asks every cycle: the comment is written once.
	if _, applied, _ := runPreflightGate(rig, mr.ID, "", true, deps); applied || len(comments) != 1 {
		t.Fatalf("re-commented: applied=%v comments=%d", applied, len(comments))
	}
	// A later gt done --async-preflight on the head may retire it and rerun.
	if retired, err := asyncpreflight.Retire(res.Marker, time.Now()); err != nil || !retired {
		t.Fatalf("hung marker not retirable: %v %v", retired, err)
	}
	if _, err := os.Stat(asyncpreflight.HungNotedPath(res.Marker)); err == nil {
		t.Fatal("hung note survived the retire")
	}
}

// A normal failed receipt still goes back to the worker as needs-repair, and
// lease_wait_exhausted keeps its behaviour.
func TestPreflightGateFailedAndLeaseStarvationStillNeedRepair(t *testing.T) {
	for _, receipt := range []string{"failed", asyncpreflight.ReceiptLeaseWaitExhausted} {
		status := asyncpreflight.StatusFailed
		if receipt == asyncpreflight.ReceiptLeaseWaitExhausted {
			status = asyncpreflight.StatusError
		}
		rig, mr, _, show, m := asyncGateFixture(t, status)
		m.ReceiptStatus = receipt
		if err := asyncpreflight.Save(asyncpreflight.ParseMRFields(mr.Description).RunPath, m); err != nil {
			t.Fatal(err)
		}
		blocked := false
		deps := preflightGateDeps{
			show:    show,
			block:   func(id, reason string) error { blocked = true; mr.Status = "blocked"; return nil },
			comment: func(string, string) error { return nil },
			now:     time.Now,
		}
		res, applied, err := runPreflightGate(rig, mr.ID, "", true, deps)
		if err != nil || res.State != asyncpreflight.GateFailed || !applied || !blocked {
			t.Fatalf("%s: res=%+v applied=%v blocked=%v err=%v", receipt, res, applied, blocked, err)
		}
	}
}
