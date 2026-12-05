package feed

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/client"
)

// nestedDialTimeout bounds one nested supervisor read so a dead child cannot
// stall the summary. It matches the pi extension's nested-count budget.
const nestedDialTimeout = 2 * time.Second

// maxNestedDepth bounds a malformed or cycling run tree.
const maxNestedDepth = 99

// nestedWalkTimeout bounds the whole nested walk, so a tree of slow or hung
// child supervisors cannot stall a status refresh.
const nestedWalkTimeout = 5 * time.Second

// maxNestedSupervisors bounds how many child supervisors one walk dials. A
// supervisor that reports an unbounded fan-out cannot turn a refresh into
// unbounded connections.
const maxNestedSupervisors = 256

// NestedDial reads one nested supervisor's run list. Tests replace it with a
// fake; production uses DialNestedSupervisor.
type NestedDial func(ctx context.Context, socket string) ([]map[string]any, error)

// DialNestedSupervisor reads a nested supervisor's run list over its control
// socket.
func DialNestedSupervisor(ctx context.Context, socket string) ([]map[string]any, error) {
	c, err := client.Dial(socket)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(ctx, nestedDialTimeout)
	defer cancel()
	var runs []map[string]any
	if err := c.CallContext(ctx, "list", nil, &runs); err != nil {
		return nil, err
	}
	return runs, nil
}

// CountNested counts active descendants of the runs on one supervisor. A pi
// child owns its own supervisor, so the tree is walked by dialing the socket
// each active pi child's PID names under socketDir. A missing or unreachable
// child contributes nothing; it is not an error for the parent's summary.
func CountNested(ctx context.Context, runs []map[string]any, socketDir func() (string, error), dial NestedDial) int {
	if dial == nil || socketDir == nil {
		return 0
	}
	root, err := socketDir()
	if err != nil {
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, nestedWalkTimeout)
	defer cancel()
	seen := map[int]bool{}
	visited := 0
	total := 0
	for _, run := range runs {
		if ctx.Err() != nil {
			break
		}
		pid, ok := activePiPID(run)
		if !ok || seen[pid] {
			continue
		}
		seen[pid] = true
		total += countDescendants(ctx, root, pid, dial, seen, &visited, 1)
	}
	return total
}

// countDescendants counts the active runs on one nested supervisor and
// recurses through its own pi children.
func countDescendants(ctx context.Context, root string, pid int, dial NestedDial, seen map[int]bool, visited *int, depth int) int {
	if depth > maxNestedDepth || *visited >= maxNestedSupervisors || ctx.Err() != nil {
		return 0
	}
	*visited++
	children, err := dial(ctx, filepath.Join(root, "avenor-mcp-"+strconv.Itoa(pid)+".sock"))
	if err != nil {
		return 0
	}
	total := 0
	for _, child := range children {
		if !activeRun(child) {
			continue
		}
		total++
		childPID, ok := activePiPID(child)
		if !ok || seen[childPID] {
			continue
		}
		seen[childPID] = true
		total += countDescendants(ctx, root, childPID, dial, seen, visited, depth+1)
	}
	return total
}

// activeRun reports whether a nested run's raw status is still live. A missing
// or null status defaults to running, the same default the pi extension's
// `run.status ?? 'running'` applies; an explicit status counts only running
// and idle.
func activeRun(run map[string]any) bool {
	value, present := run["status"]
	if !present || value == nil {
		return true
	}
	status, ok := value.(string)
	if !ok {
		return false
	}
	switch strings.ToLower(status) {
	case "running", "idle":
		return true
	default:
		return false
	}
}

// activePiPID returns the process PID of an active pi run. Only a pi run
// exposes a child supervisor to dial.
func activePiPID(run map[string]any) (int, bool) {
	if !activeRun(run) {
		return 0, false
	}
	backend, _ := run["backend"].(string)
	if !strings.EqualFold(backend, "pi") {
		return 0, false
	}
	return nestedPID(run["pid"])
}

// nestedPID reads a positive integer PID from the numeric shapes a JSON decode
// or an in-process map produces.
func nestedPID(value any) (int, bool) {
	var pid int
	switch n := value.(type) {
	case int:
		pid = n
	case int64:
		pid = int(n)
	case float64:
		if n != float64(int(n)) {
			return 0, false
		}
		pid = int(n)
	default:
		return 0, false
	}
	return pid, pid > 0
}
