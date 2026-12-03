package daemon

import (
	"strings"
	"testing"
)

func TestOpenMRWispExportsSelectOnlyOpenMergeRequests(t *testing.T) {
	exports := openMRWispExports("kasb_core")
	names := []string{}
	for _, e := range exports {
		names = append(names, e.name)
		for _, want := range []string{"`kasb_core`.wisps", "l.label = 'gt:merge-request'", "w.status <> 'closed'"} {
			if !strings.Contains(e.query, want) {
				t.Errorf("%s query lacks %q: %s", e.name, want, e.query)
			}
		}
	}
	if strings.Join(names, ",") != "open-mr-wisps,open-mr-wisp-labels,open-mr-wisp-dependencies" {
		t.Fatalf("unexpected export files: %v", names)
	}
}
