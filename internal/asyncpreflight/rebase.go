package asyncpreflight

import (
	"fmt"
	"strconv"
	"strings"
)

// RebaseRecord is what gt done did about rebasing the head onto its target
// before it pushed and started the preflight (hq-57ol36). It is stored on the
// marker (so the receipt binding shows it) and as MR description lines. A
// zero record means gt done made no rebase decision (the branch was not behind,
// or an older gt wrote the marker or MR).
type RebaseRecord struct {
	Rebased       bool   `json:"rebased,omitempty"`
	From          string `json:"rebased_from,omitempty"`          // head before the rebase
	Onto          string `json:"rebased_onto,omitempty"`          // target commit rebased onto
	Behind        int    `json:"rebase_behind,omitempty"`         // commits the head was behind the target
	SkippedReason string `json:"rebase_skipped_reason,omitempty"` // why a behind head was not rebased
}

// IsZero reports whether the record carries nothing.
func (r RebaseRecord) IsZero() bool { return r == RebaseRecord{} }

// DescriptionFields returns the MR description lines for r ("" for a zero
// record). ParseMRFields reads them back.
func (r RebaseRecord) DescriptionFields() string {
	if r.IsZero() {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "\nrebased: %t", r.Rebased)
	if r.From != "" {
		fmt.Fprintf(&b, "\nrebased_from: %s", r.From)
	}
	if r.Onto != "" {
		fmt.Fprintf(&b, "\nrebased_onto: %s", r.Onto)
	}
	fmt.Fprintf(&b, "\nrebase_behind: %d", r.Behind)
	if reason := oneLine(r.SkippedReason); reason != "" {
		fmt.Fprintf(&b, "\nrebase_skipped_reason: %s", reason)
	}
	return b.String()
}

// Summary is the one-line report gt done prints.
func (r RebaseRecord) Summary() string {
	switch {
	case r.Rebased:
		return fmt.Sprintf("rebase: rebased=true from %s onto %s (%d behind)", short(r.From), short(r.Onto), r.Behind)
	case r.SkippedReason != "":
		return fmt.Sprintf("rebase: rebased=false, %d behind, skipped: %s", r.Behind, oneLine(r.SkippedReason))
	default:
		return fmt.Sprintf("rebase: rebased=false, %d behind", r.Behind)
	}
}

// parseRebaseField sets the RebaseRecord field for an MR description key and
// reports whether key was one of them.
func (r *RebaseRecord) parseRebaseField(key, value string) bool {
	switch key {
	case "rebased":
		r.Rebased, _ = strconv.ParseBool(value)
	case "rebased_from":
		r.From = value
	case "rebased_onto":
		r.Onto = value
	case "rebase_behind":
		r.Behind, _ = strconv.Atoi(value)
	case "rebase_skipped_reason":
		r.SkippedReason = value
	default:
		return false
	}
	return true
}

func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}
