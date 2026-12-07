package witness

import (
	"encoding/json"
	"errors"
	"testing"
)

// fakeMRStore answers "bd show <id>" and the open-MR "bd query" used by
// findMRBeadForBranch.
type fakeMRStore struct {
	mrs     map[string]map[string]string // id -> {status, description}
	showErr error
}

func (f *fakeMRStore) cli() *BdCli {
	return &BdCli{Exec: func(_ string, args ...string) (string, error) {
		switch args[0] {
		case "show":
			if f.showErr != nil {
				return "", f.showErr
			}
			mr, ok := f.mrs[args[1]]
			if !ok {
				return "", errors.New("Error: no issue found matching " + args[1])
			}
			out, _ := json.Marshal([]map[string]string{{"id": args[1], "status": mr["status"], "description": mr["description"]}})
			return string(out), nil
		case "query":
			var open []map[string]string
			for id, mr := range f.mrs {
				if mr["status"] == "open" {
					open = append(open, map[string]string{"id": id, "description": mr["description"]})
				}
			}
			out, _ := json.Marshal(open)
			return string(out), nil
		}
		return "", errors.New("unexpected exec " + args[0])
	}}
}

func mrRecord(status, branch string) map[string]string {
	return map[string]string{"status": status, "description": "branch: " + branch + "\ntarget: main\nsource_issue: kasb-x\nrig: kasb_core\n"}
}

func TestCleanupWispStateForCompletion(t *testing.T) {
	const branch = "polecat/nux/kasb-x@mx1"
	tests := []struct {
		name    string
		store   *fakeMRStore
		payload *PolecatDonePayload
		want    string
	}{
		{"reported MR open", &fakeMRStore{mrs: map[string]map[string]string{"kasb-wisp-mr": mrRecord("open", branch)}},
			&PolecatDonePayload{MRID: "kasb-wisp-mr", Branch: branch}, "merge-requested"},
		{"reported MR blocked", &fakeMRStore{mrs: map[string]map[string]string{"kasb-wisp-mr": mrRecord("blocked", branch)}},
			&PolecatDonePayload{MRID: "kasb-wisp-mr", Branch: branch}, "merge-requested"},
		{"reported MR missing, no MR for branch", &fakeMRStore{},
			&PolecatDonePayload{MRID: "kasb-wisp-gone", Branch: branch}, "pending"},
		{"reported MR closed unmerged", &fakeMRStore{mrs: map[string]map[string]string{"kasb-wisp-mr": mrRecord("closed", branch)}},
			&PolecatDonePayload{MRID: "kasb-wisp-mr", Branch: branch}, "pending"},
		{"reported MR is another branch's", &fakeMRStore{mrs: map[string]map[string]string{"kasb-wisp-mr": mrRecord("open", "polecat/nux/kasb-old@mx0")}},
			&PolecatDonePayload{MRID: "kasb-wisp-mr", Branch: branch}, "pending"},
		{"no MR id but an open MR for the branch", &fakeMRStore{mrs: map[string]map[string]string{"kasb-wisp-mr": mrRecord("open", branch)}},
			&PolecatDonePayload{Branch: branch}, "merge-requested"},
		{"MR lookup outage keeps merge-requested", &fakeMRStore{showErr: errors.New("dolt: connection refused")},
			&PolecatDonePayload{MRID: "kasb-wisp-mr", Branch: branch}, "merge-requested"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := cleanupWispStateForCompletion(tt.store.cli(), t.TempDir(), tt.payload); got != tt.want {
				t.Fatalf("state = %q, want %q", got, tt.want)
			}
		})
	}
}
