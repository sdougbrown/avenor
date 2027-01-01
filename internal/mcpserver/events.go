package mcpserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runview"
)

type historyControlClient interface {
	HistoryContext(context.Context, string, *int64, int) (client.HistoryResult, error)
}

// History is runtime-scoped, unlike a durable log. Check ownership after
// reading so a concurrent resume cannot supply the previous turn's events.
func (s *Server) runHistory(ctx context.Context, cl ControlClient, ri *RunInfo, after *int64, limit int) (client.HistoryResult, bool, error) {
	h, ok := cl.(historyControlClient)
	if !ok || ri == nil || ri.RuntimeID == "" {
		return client.HistoryResult{}, false, nil
	}
	result, err := h.HistoryContext(ctx, ri.RuntimeID, after, limit)
	if err != nil {
		var rpc *client.RPCError
		if errors.As(err, &rpc) && rpc.Code == -32601 {
			return client.HistoryResult{}, false, nil
		}
		return client.HistoryResult{}, false, err
	}
	if len(result.Events) > 0 {
		status, err := cl.Status(ri.RuntimeID)
		// Unverified history must not replace an already-read terminal result.
		if err != nil || s.otherTurnOwnsSentinel(ri, stringField(status, "sentinel_file")) {
			return client.HistoryResult{}, false, nil
		}
		// Warm resumes reuse the runtime ring. Keep the current terminal
		// event, but never replay a prior turn into the new one.
		for i := len(result.Events) - 1; i >= 0; i-- {
			row := result.Events[i]
			kind := stringField(row, "event")
			if kind == "" {
				kind = stringField(row, "type")
			}
			if kind == "session.start" {
				result.Events = result.Events[i:]
				break
			}
			if kind == "session.end" && (i < len(result.Events)-1 || !isTerminalStatus(status)) {
				result.Events = result.Events[i+1:]
				break
			}
		}
	}
	return result, true, nil
}

// Protocol previews retain the output head, unlike inspect's display tail.
func historyResultPreview(status map[string]any, rows []map[string]any) string {
	for i := len(rows) - 1; i >= 0; i-- {
		if e, ok := runview.NormalizeEvent(rows[i]); ok && e.FinalOutput != "" {
			return events.BoundedFinalOutput(e.FinalOutput)
		}
	}
	return runview.BuildInspect(status, rows, nil).FinalOutput
}

type eventPage struct {
	oldestSeq *int64
	types     []string
	afterSeq  *int64
	matched   []map[string]any
	maxSeq    int64
}

func (p *eventPage) add(event map[string]any) {
	seq, ok := events.Int64(event["seq"])
	p.maxSeq = max(p.maxSeq, seq)
	if p.afterSeq != nil && (!ok || seq <= *p.afterSeq) {
		return
	}
	if p.afterSeq != nil && p.oldestSeq == nil {
		p.oldestSeq = new(seq)
	}
	if len(p.types) > 0 && !slices.Contains(p.types, stringField(event, "type")) && !slices.Contains(p.types, stringField(event, "event")) {
		return
	}
	if output := stringField(event, "final_output"); output != "" {
		if preview := events.BoundedFinalOutput(output); preview != output {
			event = maps.Clone(event)
			event["final_output"], event["final_output_truncated"] = preview, true
		}
	}
	p.matched = append(p.matched, event)
}

func (p *eventPage) page(limit int) ([]map[string]any, int64) {
	rows := p.matched
	if rows == nil {
		rows = []map[string]any{}
	}
	if p.afterSeq == nil {
		// Tail mode resumes from the source maximum, even with a type filter.
		if limit > 0 && len(rows) > limit {
			rows = rows[len(rows)-limit:]
		}
		return rows, p.maxSeq
	}
	// Cursor mode returns the oldest matches first; an empty page stays put.
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	latest := *p.afterSeq
	for _, row := range rows {
		seq, _ := events.Int64(row["seq"])
		latest = max(latest, seq)
	}
	return rows, latest
}

func readEvents(path string, types []string, limit int, afterSeq *int64) ([]map[string]any, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			if afterSeq != nil {
				return nil, *afterSeq, nil
			}
			return nil, 0, nil
		}
		return nil, 0, fmt.Errorf("read event log: %w", err)
	}
	defer f.Close()

	page := eventPage{types: types, afterSeq: afterSeq}
	scanner := bufio.NewScanner(f)
	const maxCapacity = 1024 * 1024 // 1 MiB
	buf := make([]byte, 4096)
	scanner.Buffer(buf, maxCapacity)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			continue
		}

		page.add(event)
	}

	if err := scanner.Err(); err != nil {
		return nil, 0, fmt.Errorf("scan event log: %w", err)
	}

	rows, latest := page.page(limit)
	return rows, latest, nil
}

// readFinalOutput scans a durable log without Scanner's token ceiling. It is
// used only by the explicit result fallback, never by an inspector or event
// attachment path, so a large terminal reply is returned exactly. If the
// log lacks a terminal reply, return the reduced preview with complete=false.
func readFinalOutput(path string) (string, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("read event log: %w", err)
	}
	defer f.Close()

	reader := bufio.NewReader(f)
	var output string
	r := runview.NewReducer(nil)
	for {
		line, readErr := reader.ReadBytes('\n')
		var raw map[string]any
		if len(line) > 0 && json.Unmarshal(line, &raw) == nil {
			if e, ok := runview.NormalizeEvent(raw); ok {
				if e.Event == "session.end" && e.FinalOutput != "" {
					output = e.FinalOutput
				} else if output == "" {
					r.ApplyNormalized(e)
				}
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				if output != "" {
					return output, true, nil
				}
				v := r.Snapshot()
				if v.FinalOutput != "" {
					return v.FinalOutput, false, nil
				}
				return v.AssistantText, false, nil
			}
			return "", false, fmt.Errorf("read event log: %w", readErr)
		}
	}
}
