package stable

import (
	"errors"
	"testing"

	"github.com/sdougbrown/avenor/internal/control"
)

// TestRuntimeCancelHoldsTheCancelToken covers the credential the delegation
// tool presents: a run cancels the children whose token its spawn result
// carried, and a sibling holding the parent run id all siblings share cannot
// cancel, so the tool cannot stop a peer's run or its own.
func TestRuntimeCancelHoldsTheCancelToken(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-cancel-child.sock",
		MaxRuntimes:   3,
	})
	child := &childRuntime{
		id:          "rt_child",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		parentID:    "rt_parent",
		answerToken: "tok_child",
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	// The parent cancels its child: the request reaches the cancel path.
	if err := sup.RuntimeCancelChild("tok_child", child.id); err != nil {
		t.Fatalf("parent cancel: %v", err)
	}

	// A sibling holding the parent run id every sibling shares is refused:
	// that id is not the credential.
	for _, presented := range []string{"run_parent", "tok_sibling"} {
		err := sup.RuntimeCancelChild(presented, child.id)
		if !errors.Is(err, control.ErrNotASpawnedChild) {
			t.Fatalf("cancel presented %q = %v, want ErrNotASpawnedChild", presented, err)
		}
	}
	// A caller that presents nothing is told what it is missing.
	err := sup.RuntimeCancelChild("", child.id)
	if err == nil || errors.Is(err, control.ErrNotASpawnedChild) {
		t.Fatalf("cancel with no token = %v, want a missing-credential error", err)
	}
	// An unknown runtime is refused by name.
	err = sup.RuntimeCancelChild("tok_child", "rt_missing")
	var notFound *control.RuntimeNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("unknown runtime = %v, want RuntimeNotFoundError", err)
	}
}
