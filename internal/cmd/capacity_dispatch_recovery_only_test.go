package cmd

import (
	"testing"

	"github.com/steveyegge/gastown/internal/scheduler/capacity"
)

func TestFilterDispatchPlanRecoveryOnlyRefillsFromBackfill(t *testing.T) {
	fresh := func(id string) capacity.PendingBead {
		return capacity.PendingBead{ID: id, Context: &capacity.SlingContextFields{}}
	}
	recov := func(id string) capacity.PendingBead {
		return capacity.PendingBead{ID: id, Context: &capacity.SlingContextFields{ResumeMR: "hisn-wisp-" + id}}
	}
	plan := capacity.DispatchPlan{
		ToDispatch: []capacity.PendingBead{fresh("a"), fresh("b")},
		Backfill:   []capacity.PendingBead{fresh("c"), recov("r1"), fresh("d"), recov("r2"), recov("r3")},
	}
	filterDispatchPlan(&plan, recoveryOnlyFilter)
	if len(plan.ToDispatch) != 2 || plan.ToDispatch[0].ID != "r1" || plan.ToDispatch[1].ID != "r2" {
		t.Fatalf("ToDispatch = %+v, want r1,r2", plan.ToDispatch)
	}
	if len(plan.Backfill) != 1 || plan.Backfill[0].ID != "r3" {
		t.Fatalf("Backfill = %+v, want r3", plan.Backfill)
	}
}

func TestFilterDispatchPlanNilKeepsPlan(t *testing.T) {
	plan := capacity.DispatchPlan{ToDispatch: []capacity.PendingBead{{ID: "a"}}, Backfill: []capacity.PendingBead{{ID: "b"}}}
	filterDispatchPlan(&plan, nil)
	if len(plan.ToDispatch) != 1 || len(plan.Backfill) != 1 {
		t.Fatalf("nil filter changed plan: %+v", plan)
	}
}

func TestRecoveryOnlyFilterAdmitsLandingUnblock(t *testing.T) {
	fresh := capacity.PendingBead{ID: "a", Context: &capacity.SlingContextFields{}}
	unblock := capacity.PendingBead{ID: "b", Context: &capacity.SlingContextFields{}, Labels: []string{"m1d", "landing-unblock"}}
	other := capacity.PendingBead{ID: "c", Context: &capacity.SlingContextFields{}, Labels: []string{"m1d"}}
	if recoveryOnlyFilter(fresh) || recoveryOnlyFilter(other) {
		t.Fatal("ordinary new work must stay deferred under pressure")
	}
	if !recoveryOnlyFilter(unblock) {
		t.Fatal("landing-unblock work must be admitted under pressure")
	}
}

func TestRecoveryOrLabelsFilterAdmitsMarketingAndDocsCaseInsensitively(t *testing.T) {
	keep := recoveryOrLabelsFilter([]string{"marketing", "marketing-v4", "docs", "documentation"})

	backend := capacity.PendingBead{ID: "heavy", Context: &capacity.SlingContextFields{}, Labels: []string{"kyc-generalisation"}}
	marketing := capacity.PendingBead{ID: "mkt", Context: &capacity.SlingContextFields{}, Labels: []string{"Marketing", "seo"}}
	docs := capacity.PendingBead{ID: "doc", Context: &capacity.SlingContextFields{}, Labels: []string{"documentation"}}
	recov := capacity.PendingBead{ID: "rec", Context: &capacity.SlingContextFields{ResumeMR: "kasb-wisp-1"}}
	unblock := capacity.PendingBead{ID: "unb", Context: &capacity.SlingContextFields{}, Labels: []string{"landing-unblock"}}

	if keep(backend) {
		t.Fatal("heavy backend work must remain deferred under CPU pressure")
	}
	for _, want := range []capacity.PendingBead{marketing, docs, recov, unblock} {
		if !keep(want) {
			t.Fatalf("expected %s (%v) to be admitted under CPU-only pressure", want.ID, want.Labels)
		}
	}

	// Refills slots from backfill when heavy beads sit ahead of marketing/docs.
	plan := capacity.DispatchPlan{
		ToDispatch: []capacity.PendingBead{backend},
		Backfill:   []capacity.PendingBead{marketing, docs},
	}
	filterDispatchPlan(&plan, keep)
	if len(plan.ToDispatch) != 1 || plan.ToDispatch[0].ID != "mkt" {
		t.Fatalf("ToDispatch = %+v, want [mkt]", plan.ToDispatch)
	}
	if len(plan.Backfill) != 1 || plan.Backfill[0].ID != "doc" {
		t.Fatalf("Backfill = %+v, want [doc]", plan.Backfill)
	}
}

func TestIntersectAllowLabels(t *testing.T) {
	got, ok := intersectAllowLabels(nil, []string{" marketing ", "", "docs"})
	if !ok || len(got) != 2 || got[0] != "marketing" || got[1] != "docs" {
		t.Fatalf("nil configured: got (%v, %v), want ([marketing docs], true)", got, ok)
	}
	got, ok = intersectAllowLabels([]string{"docs", "backend"}, []string{"marketing", "DOCS"})
	if !ok || len(got) != 1 || got[0] != "DOCS" {
		t.Fatalf("overlap: got (%v, %v), want ([DOCS], true)", got, ok)
	}
	got, ok = intersectAllowLabels([]string{"backend"}, []string{"marketing", "docs"})
	if ok || len(got) != 0 {
		t.Fatalf("disjoint: got (%v, %v), want (nil, false)", got, ok)
	}
}
