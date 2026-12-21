package feed

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/runstate"
)

// statusEventTypes are the supervisor events that can change the run-set
// summary. Agent output and tool events cannot, so the feed ignores them. A
// lagged notification means events were dropped, so the feed resnapshots.
var statusEventTypes = map[string]struct{}{
	"session.start":       {},
	"session.end":         {},
	"agent.status":        {},
	"permission.request":  {},
	"permission.response": {},
	"client.lagged":       {},
	"subscriber.lagged":   {},
}

// statusEventTriggers reports whether an event asks for a fresh summary.
func statusEventTriggers(name string) bool {
	_, ok := statusEventTypes[name]
	return ok
}

// defaultStatusDebounce coalesces a burst of lifecycle events into one read.
// It is not a poll: the timer only runs after an event asks for a refresh.
const defaultStatusDebounce = 50 * time.Millisecond

// StatusValue is the JSON value a status feed publishes. The shape is the poo
// view-feed contract: one {"data": {...}} line, latest value wins.
type StatusValue struct {
	Runs        StatusRuns `json:"runs"`
	NestedTotal int        `json:"nested_total"`
	// Unread is always zero. The supervisor holds no read state for a CLI
	// consumer; the field stays in the shape the view host reads.
	Unread int `json:"unread"`
	// Errors counts failed refreshes since the last successful one, so a
	// transient supervisor failure is visible without dropping the last
	// known counts.
	Errors int `json:"errors"`
	// Children lists the counted runs when the supervisor serves one
	// conversation. A shared supervisor leaves it nil so no other
	// conversation's run leaks into the summary.
	Children []StatusChild `json:"children,omitempty"`
	// Truncated reports that the encoded line would have exceeded the view
	// value limit, so children were dropped from the end.
	Truncated bool `json:"truncated,omitempty"`
}

// StatusChild is one counted run in the bounded children list. It carries
// only display metadata: no output, paths, process ids, credentials or
// permission payloads.
type StatusChild struct {
	RuntimeID         string `json:"runtime_id"`
	Label             string `json:"label"`
	Agent             string `json:"agent"`
	Backend           string `json:"backend"`
	Model             string `json:"model"`
	Status            string `json:"status"`
	Phase             string `json:"phase"`
	PendingPermission bool   `json:"pending_permission"`
}

// StatusRuns partitions the bound runs into the states a footer distinguishes.
type StatusRuns struct {
	Running     int `json:"running"`
	Blocked     int `json:"blocked"`
	Unavailable int `json:"unavailable"`
}

// StatusSource is the supervisor a status feed reads: its current run list and
// a stream of event names that can change it.
type StatusSource interface {
	List(ctx context.Context) ([]map[string]any, error)
	Events() <-chan string
}

// Status streams the bound run set as poo view-feed data.
type Status struct {
	Source StatusSource
	Out    io.Writer
	Log    io.Writer
	// Nested counts active descendants across nested supervisors. It is
	// optional: a nil counter reports no descendants.
	Nested   func(context.Context, []map[string]any) int
	Debounce time.Duration
	// Children publishes the counted runs alongside the totals. Only a
	// supervisor serving one conversation may set it; a shared supervisor
	// would expose another conversation's runs.
	Children bool
}

// Run writes one data line at start, then one whenever the summary changes.
// It returns 0 on context cancellation. It returns 1 when the event stream ends
// or a write fails, so the host restarts a feed whose supervisor went away.
func (s Status) Run(ctx context.Context) int {
	if s.Out == nil {
		s.Out = io.Discard
	}
	if s.Log == nil {
		s.Log = io.Discard
	}
	if s.Source == nil {
		fmt.Fprintln(s.Log, "feed status: no supervisor source")
		return 1
	}
	debounce := s.Debounce
	if debounce <= 0 {
		debounce = defaultStatusDebounce
	}

	value, err := s.refresh(ctx)
	if err != nil {
		fmt.Fprintf(s.Log, "feed status: read the bound runs: %v\n", err)
		return 1
	}
	if err := s.write(value); err != nil {
		fmt.Fprintf(s.Log, "feed status: %v\n", err)
		return 1
	}
	last := value

	timer := time.NewTimer(debounce)
	if !timer.Stop() {
		<-timer.C
	}
	armed := false
	var errors int
	events := s.Source.Events()
	for {
		select {
		case <-ctx.Done():
			return 0
		case name, ok := <-events:
			if !ok {
				if ctx.Err() != nil {
					return 0
				}
				return 1
			}
			if !statusEventTriggers(name) {
				continue
			}
			// Arm once per window: a continuous burst coalesces into the
			// refresh that is already scheduled instead of postponing it.
			if !armed {
				timer.Reset(debounce)
				armed = true
			}
		case <-timer.C:
			armed = false
			next, err := s.refresh(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return 0
				}
				errors++
				fmt.Fprintf(s.Log, "feed status: read the bound runs: %v\n", err)
				next = last
				next.Errors = errors
			} else {
				errors = 0
			}
			if statusValueEqual(next, last) {
				continue
			}
			if err := s.write(next); err != nil {
				fmt.Fprintf(s.Log, "feed status: %v\n", err)
				return 1
			}
			last = next
		}
	}
}

// refresh reads the bound runs and summarizes them.
func (s Status) refresh(ctx context.Context) (StatusValue, error) {
	runs, err := s.Source.List(ctx)
	if err != nil {
		return StatusValue{}, err
	}
	nested := 0
	if s.Nested != nil {
		nested = s.Nested(ctx, runs)
	}
	return boundStatusValue(summarizeRuns(runs, nested, s.Children)), nil
}

// maxStatusLineBytes bounds one encoded view-feed line below poo's 64 KiB
// view-value limit.
const maxStatusLineBytes = 60 * 1024

// statusLine marshals the {"data": ...} envelope a status feed writes.
func statusLine(value StatusValue) ([]byte, error) {
	return json.Marshal(struct {
		Data StatusValue `json:"data"`
	}{Data: value})
}

// write emits one view-feed line.
func (s Status) write(value StatusValue) error {
	line, err := statusLine(value)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(s.Out, "%s\n", line)
	return err
}

// boundStatusValue drops children from the end until the encoded line fits the
// view-value budget, marking the value truncated. Totals stay unchanged.
func boundStatusValue(value StatusValue) StatusValue {
	if len(value.Children) == 0 {
		return value
	}
	full, err := statusLine(value)
	if err == nil && len(full) <= maxStatusLineBytes {
		return value
	}
	// Binary search the longest prefix that fits, so a large run set costs a
	// handful of encodings instead of one per dropped child.
	fits := func(n int) bool {
		candidate := value
		candidate.Children = value.Children[:n]
		candidate.Truncated = n < len(value.Children)
		line, err := statusLine(candidate)
		return err == nil && len(line) <= maxStatusLineBytes
	}
	best := -1
	for lo, hi := 0, len(value.Children)-1; lo <= hi; {
		mid := lo + (hi-lo)/2
		if fits(mid) {
			best = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	out := value
	out.Truncated = true
	if best <= 0 {
		out.Children = nil
	} else {
		out.Children = append([]StatusChild(nil), value.Children[:best]...)
	}
	return out
}

// statusValueEqual compares the full published value, including children. A
// refresh that swaps one running child for another has the same totals and
// must still publish.
func statusValueEqual(a, b StatusValue) bool {
	if a.Runs != b.Runs || a.NestedTotal != b.NestedTotal || a.Unread != b.Unread || a.Errors != b.Errors || a.Truncated != b.Truncated {
		return false
	}
	if len(a.Children) != len(b.Children) {
		return false
	}
	for i := range a.Children {
		if a.Children[i] != b.Children[i] {
			return false
		}
	}
	return true
}

// summarizeRuns partitions the runs from one supervisor snapshot. A run with a
// pending permission is blocked even when its lifecycle status still reads
// running. A terminal run is not counted. An unrecognized status is
// unavailable, the same fallback a reader shows when it cannot name a run.
func summarizeRuns(runs []map[string]any, nested int, includeChildren bool) StatusValue {
	value := StatusValue{NestedTotal: nested}
	for _, run := range runs {
		pending, _ := run["pending_permission"].(bool)
		status := runstate.RuntimeStatus(statusString(run, "status"))
		phase := runstate.Phase(statusString(run, "phase"))
		translated := runstate.Translate(status, phase)
		counted := true
		switch {
		case pending:
			value.Runs.Blocked++
		case !translated.StatusRecognized:
			value.Runs.Unavailable++
		case translated.TurnComplete:
			counted = false
		case translated.Status == runstate.StatusRunning || translated.Status == runstate.StatusWaiting:
			value.Runs.Running++
		default:
			value.Runs.Unavailable++
		}
		if counted && includeChildren {
			value.Children = append(value.Children, statusChild(run, pending))
		}
	}
	if includeChildren {
		slices.SortFunc(value.Children, func(a, b StatusChild) int {
			return compareRuntimeIDs(a.RuntimeID, b.RuntimeID)
		})
	}
	return value
}

// statusChild copies only the display fields a status consumer needs.
func statusChild(run map[string]any, pending bool) StatusChild {
	return StatusChild{
		RuntimeID:         statusString(run, "runtime_id"),
		Label:             statusString(run, "label"),
		Agent:             statusStringFallback(run, "agent", "effective_agent"),
		Backend:           statusStringFallback(run, "backend", "effective_backend"),
		Model:             statusStringFallback(run, "model", "effective_model"),
		Status:            statusString(run, "status"),
		Phase:             statusString(run, "phase"),
		PendingPermission: pending,
	}
}

// compareRuntimeIDs orders runtime ids naturally: equal prefixes compare the
// trailing numeric suffix, everything else compares as strings.
func compareRuntimeIDs(a, b string) int {
	prefixA, digitsA, okA := splitTrailingDigits(a)
	prefixB, digitsB, okB := splitTrailingDigits(b)
	if okA && okB && prefixA == prefixB {
		if c := compareDecimalStrings(digitsA, digitsB); c != 0 {
			return c
		}
	}
	return strings.Compare(a, b)
}

// splitTrailingDigits returns the prefix and trailing digit run of an id.
func splitTrailingDigits(id string) (prefix, digits string, ok bool) {
	i := len(id)
	for i > 0 && id[i-1] >= '0' && id[i-1] <= '9' {
		i--
	}
	if i == len(id) {
		return id, "", false
	}
	return id[:i], id[i:], true
}

// compareDecimalStrings compares two digit runs by numeric value without
// parsing them into a fixed-width integer.
func compareDecimalStrings(a, b string) int {
	a = strings.TrimLeft(a, "0")
	b = strings.TrimLeft(b, "0")
	if len(a) != len(b) {
		return cmp.Compare(len(a), len(b))
	}
	return strings.Compare(a, b)
}

// statusString reads one string field from a run map.
func statusString(run map[string]any, key string) string {
	value, _ := run[key].(string)
	return value
}

// statusStringFallback reads a string field and falls back when it is empty.
func statusStringFallback(run map[string]any, key, fallback string) string {
	if value := statusString(run, key); value != "" {
		return value
	}
	return statusString(run, fallback)
}
