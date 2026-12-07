package cmd

import (
	"errors"
	"testing"

	"github.com/steveyegge/gastown/internal/polecat"
)

func TestEffectivePolecatDirCap(t *testing.T) {
	tests := []struct {
		name       string
		configured int
		want       int
	}{
		{"negative uses floor", -1, minPolecatDirsPerRig},
		{"zero uses floor", 0, minPolecatDirsPerRig},
		{"default below floor uses floor", 10, minPolecatDirsPerRig},
		{"one below floor uses floor", minPolecatDirsPerRig - 1, minPolecatDirsPerRig},
		{"floor remains floor", minPolecatDirsPerRig, minPolecatDirsPerRig},
		{"above floor is honored", 45, 45},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := effectivePolecatDirCap(tt.configured); got != tt.want {
				t.Errorf("effectivePolecatDirCap(%d) = %d, want %d", tt.configured, got, tt.want)
			}
		})
	}
}

// hq-0fjoiu (B): max_polecat_dirs decouples the directory cap from admission.
func TestPolecatDirCap(t *testing.T) {
	tests := []struct {
		name              string
		dirs, maxPolecats int
		want              int
	}{
		{"unset keeps old behaviour (floor)", 0, 10, minPolecatDirsPerRig},
		{"unset keeps old behaviour (max_polecats)", 0, 34, 34},
		{"negative is unset", -1, 7, minPolecatDirsPerRig},
		{"set above floor", 40, 7, 40},
		{"set below floor is honoured", 20, 7, 20},
		{"never below max_polecats", 5, 7, 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := polecatDirCap(tt.dirs, tt.maxPolecats); got != tt.want {
				t.Errorf("polecatDirCap(%d, %d) = %d, want %d", tt.dirs, tt.maxPolecats, got, tt.want)
			}
		})
	}
}

// hq-0fjoiu: a refused first candidate no longer forces a new name.
func TestReuseIdleCandidates(t *testing.T) {
	pool := []string{"atom", "brahmin", "chrome", "dust", "enclave", "fury", "ghoul"}
	nextFrom := func(skip map[string]bool) (string, error) {
		for _, n := range pool {
			if !skip[n] {
				return n, nil
			}
		}
		return "", nil
	}
	t.Run("second candidate reused", func(t *testing.T) {
		var tried, refused []string
		name, _, ok := reuseIdleCandidates("atom", nextFrom, func(n string) (*polecat.NameLease, error) {
			tried = append(tried, n)
			if n == "atom" {
				return nil, polecat.ErrPolecatNeedsRecovery
			}
			return nil, nil
		}, func(n string, err error) { refused = append(refused, n) })
		if !ok || name != "brahmin" || len(tried) != 2 || len(refused) != 1 || refused[0] != "atom" {
			t.Fatalf("ok=%v name=%q tried=%v refused=%v", ok, name, tried, refused)
		}
	})
	t.Run("all refused: allocate new, bounded, each once", func(t *testing.T) {
		seen := map[string]int{}
		_, _, ok := reuseIdleCandidates("atom", nextFrom, func(n string) (*polecat.NameLease, error) {
			seen[n]++
			return nil, errors.New("live gate refused")
		}, func(string, error) {})
		if ok || len(seen) != maxIdleReuseCandidates {
			t.Fatalf("ok=%v tried=%v", ok, seen)
		}
		for n, c := range seen {
			if c != 1 {
				t.Fatalf("%s tried %d times", n, c)
			}
		}
	})
	t.Run("pool exhausted early", func(t *testing.T) {
		calls := 0
		_, _, ok := reuseIdleCandidates("atom", func(skip map[string]bool) (string, error) { return "", nil },
			func(string) (*polecat.NameLease, error) { calls++; return nil, errors.New("no") }, func(string, error) {})
		if ok || calls != 1 {
			t.Fatalf("ok=%v calls=%d", ok, calls)
		}
	})
	t.Run("lookup error stops", func(t *testing.T) {
		calls := 0
		_, _, ok := reuseIdleCandidates("atom", func(map[string]bool) (string, error) { return "brahmin", errors.New("dolt down") },
			func(string) (*polecat.NameLease, error) { calls++; return nil, errors.New("no") }, func(string, error) {})
		if ok || calls != 1 {
			t.Fatalf("ok=%v calls=%d", ok, calls)
		}
	})
}
