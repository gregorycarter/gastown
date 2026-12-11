package cmd

import (
	"errors"
	"testing"

	"github.com/steveyegge/gastown/internal/config"
)

func TestShouldSkipDrainUntilIdle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		hasPromptDetection bool
		waitErr            error
		want               bool
	}{
		{"prompt aware idle", true, nil, false},
		{"prompt aware busy", true, errors.New("timeout"), true},
		{"no prompt detection busy", false, errors.New("timeout"), false},
		{"no prompt detection idle", false, nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldSkipDrainUntilIdle(tt.hasPromptDetection, tt.waitErr); got != tt.want {
				t.Errorf("shouldSkipDrainUntilIdle(%v, %v) = %v, want %v", tt.hasPromptDetection, tt.waitErr, got, tt.want)
			}
		})
	}
}

func TestResolvePollerAgentPreset(t *testing.T) {
	t.Parallel()

	if p := resolvePollerAgentPreset("mayor-opus", "node,claude"); p == nil || p.Name != config.AgentClaude || p.ReadyPromptPrefix == "" {
		t.Fatalf("resolvePollerAgentPreset(mayor-opus, node,claude) = %+v, want Claude preset with ReadyPromptPrefix", p)
	}
	if p := resolvePollerAgentPreset("codex-isolated", "codex"); p == nil || p.Name != config.AgentCodex {
		t.Fatalf("resolvePollerAgentPreset(codex-isolated, codex) = %+v, want Codex preset", p)
	}
	if p := resolvePollerAgentPreset("unknown-custom", "python"); p != nil {
		t.Fatalf("resolvePollerAgentPreset(unknown-custom, python) = %+v, want nil", p)
	}
}
