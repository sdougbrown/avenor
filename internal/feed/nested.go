package feed

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
const nestedWalkTimeout = 10 * time.Second

// nestedDialConcurrency bounds dials in flight, mirroring the pi extension's
// limiter. A wider tree must not serialize into the walk budget.
const nestedDialConcurrency = 16

// maxNestedSupervisors bounds how many child supervisors one walk dials. A
// supervisor that reports an unbounded fan-out cannot turn a refresh into
// unbounded connections.
const maxNestedSupervisors = 256

// NestedDial reads one nested supervisor's run list. Tests replace it with a
// fake; production uses DialNestedSupervisor.
type NestedDial func(ctx context.Context, socket string) ([]map[string]any, error)

// DialNestedSupervisor reads a nested supervisor's run list over its control
// socket. The dial itself runs beside the timeout, so a connect that hangs
// cannot outlast the walk budget; a client that resolves late is closed.
func DialNestedSupervisor(ctx context.Context, socket string) ([]map[string]any, error) {
	ctx, cancel := context.WithTimeout(ctx, nestedDialTimeout)
	defer cancel()
	type result struct {
		runs []map[string]any
		err  error
	}
	done := make(chan result, 1)
	go func() {
		c, err := client.Dial(socket)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer c.Close()
		var runs []map[string]any
		err = c.CallContext(ctx, "list", nil, &runs)
		done <- result{runs: runs, err: err}
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-done:
		return result.runs, result.err
	}
}

// CountNested counts active descendants of the runs on one supervisor. A pi
// child owns its own supervisor, so the tree is walked by dialing the socket
// each active pi child's PID names under socketDir. A missing or unreachable
// child contributes nothing; it is not an error for the parent's summary.
func CountNested(ctx context.Context, runs []map[string]any, socketDir func() (string, error), dial NestedDial) int {
	return countNested(ctx, runs, socketDir, dial, nil)
}

// CountNestedPerRoot attributes each descendant to its active root in a single walk.
func CountNestedPerRoot(ctx context.Context, runs []map[string]any, socketDir func() (string, error), dial NestedDial) map[string]int {
	counts := make(map[string]int)
	countNested(ctx, runs, socketDir, dial, counts)
	return counts
}

func countNested(ctx context.Context, runs []map[string]any, socketDir func() (string, error), dial NestedDial, counts map[string]int) int {
	if dial == nil || socketDir == nil {
		return 0
	}
	root, err := socketDir()
	if err != nil {
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, nestedWalkTimeout)
	defer cancel()
	walk := &nestedWalk{
		ctx:  ctx,
		root: root,
		dial: dial,
		sem:  make(chan struct{}, nestedDialConcurrency),
		seen: map[int]bool{}, counts: counts,
	}
	for _, run := range runs {
		var id string
		if counts != nil && activeRun(run) {
			id, _ = run["run_id"].(string)
			if id == "" {
				id, _ = run["runtime_id"].(string)
			}
			if id != "" {
				walk.mu.Lock()
				if _, ok := counts[id]; !ok {
					counts[id] = 0
				}
				walk.mu.Unlock()
			}
		}
		pid, ok := activePiPID(run)
		if !ok || !walk.claim(pid) {
			continue
		}
		walk.start(pid, 1, id)
	}
	walk.wg.Wait()
	return walk.total
}

// nestedWalk is one concurrent traversal. Dials run through sem, while the
// seen set, visited count and total are guarded because children finish on
// their own goroutines.
type nestedWalk struct {
	ctx  context.Context
	root string
	dial NestedDial
	sem  chan struct{}
	wg   sync.WaitGroup
	mu   sync.Mutex
	seen map[int]bool

	counts  map[string]int
	visited int
	total   int
}

// claim reserves one child PID for the walk; a second sighting is not counted.
func (w *nestedWalk) claim(pid int) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.seen[pid] {
		return false
	}
	w.seen[pid] = true
	return true
}

// start launches one supervisor read. Adding to the wait group from inside a
// running read is safe because the parent's own Done has not run yet.
func (w *nestedWalk) start(pid, depth int, id string) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.descend(pid, depth, id)
	}()
}

// descend reads one supervisor and starts its active pi children.
func (w *nestedWalk) descend(pid, depth int, id string) {
	if depth > maxNestedDepth || w.ctx.Err() != nil {
		return
	}
	w.mu.Lock()
	if w.visited >= maxNestedSupervisors {
		w.mu.Unlock()
		return
	}
	w.visited++
	w.mu.Unlock()

	select {
	case w.sem <- struct{}{}:
	case <-w.ctx.Done():
		return
	}
	children, err := w.dial(w.ctx, filepath.Join(w.root, "avenor-mcp-"+strconv.Itoa(pid)+".sock"))
	<-w.sem
	if err != nil {
		return
	}

	for _, child := range children {
		if !activeRun(child) {
			continue
		}
		w.mu.Lock()
		w.total++
		if id != "" {
			w.counts[id]++
		}
		w.mu.Unlock()
		childPID, ok := activePiPID(child)
		if !ok || depth+1 > maxNestedDepth || !w.claim(childPID) {
			continue
		}
		w.start(childPID, depth+1, id)
	}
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
