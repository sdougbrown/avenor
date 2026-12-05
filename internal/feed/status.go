package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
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
			if next == last {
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
	return summarizeRuns(runs, nested), nil
}

// write emits one view-feed line.
func (s Status) write(value StatusValue) error {
	line, err := json.Marshal(struct {
		Data StatusValue `json:"data"`
	}{Data: value})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(s.Out, "%s\n", line)
	return err
}

// summarizeRuns partitions the runs from one supervisor snapshot. A run with a
// pending permission is blocked even when its lifecycle status still reads
// running. A terminal run is not counted. An unrecognized status is
// unavailable, the same fallback a reader shows when it cannot name a run.
func summarizeRuns(runs []map[string]any, nested int) StatusValue {
	value := StatusValue{NestedTotal: nested}
	for _, run := range runs {
		if pending, _ := run["pending_permission"].(bool); pending {
			value.Runs.Blocked++
			continue
		}
		status := runstate.RuntimeStatus(statusString(run, "status"))
		phase := runstate.Phase(statusString(run, "phase"))
		translated := runstate.Translate(status, phase)
		if !translated.StatusRecognized {
			value.Runs.Unavailable++
			continue
		}
		if translated.TurnComplete {
			continue
		}
		switch translated.Status {
		case runstate.StatusRunning, runstate.StatusWaiting:
			value.Runs.Running++
		default:
			value.Runs.Unavailable++
		}
	}
	return value
}

// statusString reads one string field from a run map.
func statusString(run map[string]any, key string) string {
	value, _ := run[key].(string)
	return value
}
