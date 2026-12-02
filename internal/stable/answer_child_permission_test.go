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

// TestRuntimeAnswerChildPermissionHoldsTheAnswerToken covers the credential the
// delegation tool presents: a run answers the children whose token its spawn
// result carried, and a sibling holding the parent run id all siblings share
// cannot answer, so the tool cannot clear a peer's gate or its own.
func TestRuntimeAnswerChildPermissionHoldsTheAnswerToken(t *testing.T) {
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
		answerToken: "tok_child",
		fileHandler: handler,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	// The parent answers its child: the response lands where the handler reads.
	if err := sup.RuntimeAnswerChildPermission("tok_child", child.id, "", "allow", "ship it"); err != nil {
		t.Fatalf("parent answer: %v", err)
	}
	response, err := os.ReadFile(responsePath)
	if err != nil {
		t.Fatalf("the answer is not where the handler reads: %v", err)
	}
	if got := string(response); !strings.Contains(got, `"option_id":"allow"`) {
		t.Fatalf("response = %q, want the allow option", got)
	}

	// A sibling holding the parent run id every sibling shares is refused: that
	// id is not the credential.
	if err := os.Remove(responsePath); err != nil {
		t.Fatalf("clear response: %v", err)
	}
	for _, presented := range []string{"run_parent", "tok_sibling"} {
		err := sup.RuntimeAnswerChildPermission(presented, child.id, "", "allow", "")
		if !errors.Is(err, control.ErrNotASpawnedChild) {
			t.Fatalf("answer presented %q = %v, want ErrNotASpawnedChild", presented, err)
		}
	}
	// A caller that presents nothing is told what it is missing.
	if err := sup.RuntimeAnswerChildPermission("", child.id, "", "allow", ""); err == nil || errors.Is(err, control.ErrNotASpawnedChild) {
		t.Fatalf("answer with no token = %v, want a missing-credential error", err)
	}
	// An option the request does not offer is refused rather than written.
	err = sup.RuntimeAnswerChildPermission("tok_child", child.id, "", "escalate", "")
	var notOffered *permission.ErrOptionNotOffered
	if !errors.As(err, &notOffered) {
		t.Fatalf("unoffered option = %v, want ErrOptionNotOffered", err)
	}
}
