package beads

import "testing"

func TestParsePendingMRSources(t *testing.T) {
	out := []byte(`[
  {"id": "kasb-wisp-ght8p", "description": "branch: rig-monitor/kasb-0323-0324-pins\ntarget: main\nsource_issue: kasb-hkna4\nworker: rig-monitor\n"},
  {"id": "kasb-wisp-6jm2c", "description": "source_issue: kasb-tqzfo\n"},
  {"id": "kasb-wisp-aaaaa", "description": "source_issue: kasb-tqzfo\n"},
  {"id": "kasb-wisp-nosrc", "description": "branch: x\n"},
  {"id": "kasb-wisp-empty", "description": ""}
]`)
	got, err := parsePendingMRSources(out)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	want := map[string]string{"kasb-hkna4": "kasb-wisp-ght8p", "kasb-tqzfo": "kasb-wisp-aaaaa"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s -> %q, want %q", k, got[k], v)
		}
	}
}

func TestParsePendingMRSourcesEmptyAndBad(t *testing.T) {
	for _, in := range []string{"", "  ", "null", "[]"} {
		got, err := parsePendingMRSources([]byte(in))
		if err != nil || len(got) != 0 {
			t.Errorf("%q: got %v, %v; want empty, nil", in, got, err)
		}
	}
	if _, err := parsePendingMRSources([]byte("Error: no beads database found")); err == nil {
		t.Error("non-JSON output must be an error, so the caller falls back and warns")
	}
}
