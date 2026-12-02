package stable

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/permission"
)

// TestRuntimeAnswerChildPermissionHoldsTheParentEdge covers the credential the
// delegation tool presents: a run answers the children it spawned, and presenting
// its own run id for itself is refused, so the tool cannot clear the gate the run
// just tripped.
func TestRuntimeAnswerChildPermissionHoldsTheParentEdge(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-answer-child.sock",
		MaxRuntimes:   3,
	})
	dir := t.TempDir()
	handler := permission.NewFileHandler(filepath.Join(dir, "child.env.perm"))
	requestPath, responsePath := permission.FilePaths(handler.BasePath)
	if err := os.WriteFile(requestPath, []byte(`{"request_id":"9","options":[{"optionId":"allow","kind":"allow"},{"optionId":"deny","kind":"reject"}]}`), 0o600); err != nil {
		t.Fatalf("publish request: %v", err)
	}
	child := &childRuntime{
		id:          "rt_child",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		parentID:    "rt_parent",
		parentRunID: "run_parent",
		fileHandler: handler,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	// The parent answers its child: the response lands where the handler reads.
	if err := sup.RuntimeAnswerChildPermission("run_parent", child.id, "", "allow", "ship it"); err != nil {
		t.Fatalf("parent answer: %v", err)
	}
	response, err := os.ReadFile(responsePath)
	if err != nil {
		t.Fatalf("the answer is not where the handler reads: %v", err)
	}
	if got := string(response); !strings.Contains(got, `"option_id":"allow"`) {
		t.Fatalf("response = %q, want the allow option", got)
	}

	// The same run answering itself is refused: its own run id is not its parent.
	if err := os.Remove(responsePath); err != nil {
		t.Fatalf("clear response: %v", err)
	}
	err = sup.RuntimeAnswerChildPermission("run_child", child.id, "", "allow", "")
	if !errors.Is(err, control.ErrNotASpawnedChild) {
		t.Fatalf("self answer = %v, want ErrNotASpawnedChild", err)
	}
	// A sibling's run id is refused the same way.
	if err := sup.RuntimeAnswerChildPermission("run_sibling", child.id, "", "allow", ""); !errors.Is(err, control.ErrNotASpawnedChild) {
		t.Fatalf("sibling answer = %v, want ErrNotASpawnedChild", err)
	}
	// An option the request does not offer is refused rather than written.
	err = sup.RuntimeAnswerChildPermission("run_parent", child.id, "", "escalate", "")
	var notOffered *permission.ErrOptionNotOffered
	if !errors.As(err, &notOffered) {
		t.Fatalf("unoffered option = %v, want ErrOptionNotOffered", err)
	}
}
