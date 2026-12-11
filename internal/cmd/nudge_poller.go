package cmd

import (
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/steveyegge/gastown/internal/config"
	"github.com/steveyegge/gastown/internal/nudge"
	"github.com/steveyegge/gastown/internal/tmux"
	"github.com/steveyegge/gastown/internal/workspace"
)

var (
	nudgePollerIntervalFlag string
	nudgePollerIdleFlag     string
)

func init() {
	rootCmd.AddCommand(nudgePollerCmd)
	nudgePollerCmd.Flags().StringVar(&nudgePollerIntervalFlag, "interval", nudge.DefaultPollInterval, "Poll interval (e.g., 10s, 30s)")
	nudgePollerCmd.Flags().StringVar(&nudgePollerIdleFlag, "idle-timeout", nudge.DefaultIdleTimeout, "How long to wait for agent idle before skipping")
}

var nudgePollerCmd = &cobra.Command{
	Use:    "nudge-poller <session>",
	Short:  "Background nudge queue poller for non-Claude agents",
	Hidden: true, // Internal command — launched by crew manager, not by users.
	Long: `Polls the nudge queue for a tmux session and drains it when the agent
is idle. This is the background equivalent of Claude's UserPromptSubmit hook
drain — it ensures queued nudges are delivered to agents that lack
turn-boundary hooks (Gemini, Codex, Cursor, etc.).

This command runs as a long-lived background process. It exits when:
  - The target tmux session dies
  - It receives SIGTERM (from StopPoller or session teardown)
  - The poll loop encounters an unrecoverable error

Normally launched automatically by 'gt crew start' for non-Claude agents.
Not intended for direct user invocation.`,
	Args: cobra.ExactArgs(1),
	RunE: runNudgePoller,
}

func runNudgePoller(cmd *cobra.Command, args []string) error {
	sessionName := args[0]

	townRoot, err := workspace.FindFromCwdOrError()
	if err != nil {
		return fmt.Errorf("cannot find town root: %w", err)
	}

	pollInterval, err := time.ParseDuration(nudgePollerIntervalFlag)
	if err != nil {
		return fmt.Errorf("invalid --interval: %w", err)
	}

	idleTimeout, err := time.ParseDuration(nudgePollerIdleFlag)
	if err != nil {
		return fmt.Errorf("invalid --idle-timeout: %w", err)
	}

	t := tmux.NewTmux()

	// Verify session exists before starting the loop.
	if exists, _ := t.HasSession(sessionName); !exists {
		return fmt.Errorf("session %q not found", sessionName)
	}

	// Resolve nudge options once at startup: if the target agent uses Escape
	// as cancel (e.g., Gemini CLI), skip the Escape keystroke during delivery
	// to avoid canceling in-flight generation. (GH#gt-wasn)
	// Also resolve custom aliases (e.g. mayor-opus, codex-isolated) via
	// GT_PROCESS_NAMES so prompt-based idle gating is never bypassed.
	nudgeOpts := tmux.NudgeOpts{TownRoot: townRoot}
	agentName, _ := t.GetEnvironment(sessionName, "GT_AGENT")
	processNames, _ := t.GetEnvironment(sessionName, "GT_PROCESS_NAMES")
	hasPromptDetection := false
	if preset := resolvePollerAgentPreset(agentName, processNames); preset != nil {
		hasPromptDetection = preset.ReadyPromptPrefix != ""
		if preset.EscapeCancelsRequest || preset.Name == config.AgentClaude {
			nudgeOpts.SkipEscape = true
		}
	}

	// Set up signal handling for graceful shutdown.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-sigCh:
			return nil // graceful shutdown

		case <-ticker.C:
			// Check if session still exists.
			if exists, _ := t.HasSession(sessionName); !exists {
				return nil // session gone, exit
			}

			// Check if there are queued nudges.
			if n, _ := nudge.Pending(townRoot, sessionName); n == 0 {
				continue
			}

			// For runtimes with prompt detection, defer delivery until the session
			// is actually idle. Runtimes without prompt detection preserve the old
			// best-effort behavior and drain on the poll interval.
			waitErr := t.WaitForIdle(sessionName, idleTimeout)
			if shouldSkipDrainUntilIdle(hasPromptDetection, waitErr) {
				continue
			}

			// Drain and inject.
			drained, err := nudge.Drain(townRoot, sessionName)
			if err != nil {
				fmt.Fprintf(os.Stderr, "nudge-poller: drain error for %s: %v\n", sessionName, err)
				continue
			}
			if len(drained) == 0 {
				continue // someone else drained it
			}

			formatted := nudge.FormatForInjectionForSession(drained, sessionName)
			if err := t.NudgeSessionWithOpts(sessionName, formatted, nudgeOpts); err != nil {
				fmt.Fprintf(os.Stderr, "nudge-poller: injection error for %s: %v\n", sessionName, err)
				requeueDrainedNudges(townRoot, sessionName, "nudge-poller", drained)
			}
		}
	}
}

func shouldSkipDrainUntilIdle(hasPromptDetection bool, waitErr error) bool {
	return hasPromptDetection && waitErr != nil
}

func resolvePollerAgentPreset(agentName, processNames string) *config.AgentPresetInfo {
	if agentName != "" {
		if preset := config.GetAgentPresetByName(agentName); preset != nil {
			return preset
		}
	}
	trimmed := strings.TrimSpace(processNames)
	if trimmed == "codex" {
		return config.GetAgentPreset(config.AgentCodex)
	}
	for _, part := range strings.Split(trimmed, ",") {
		if strings.TrimSpace(part) == "claude" {
			return config.GetAgentPreset(config.AgentClaude)
		}
	}
	return nil
}
