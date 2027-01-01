package client_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/control/controltest"
	"github.com/sdougbrown/avenor/internal/events"
)

// TestSubscribeRuntimeWithoutExplicitSubscribeDeliversEvents pins issue #262:
// SubscribeRuntime must send the control server's subscribe method itself, so
// the connection lands in the server's subscriber set and receives published
// events without the caller having to call subscribe first.
func TestSubscribeRuntimeWithoutExplicitSubscribeDeliversEvents(t *testing.T) {
	c, srv := dialTestSupervisor(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	eventCh := c.SubscribeRuntime(ctx, "rt_1")

	srv.PublishEvent(events.Event{
		Event: "session.end",
		Fields: map[string]any{
			"runtime_id":  "rt_1",
			"stop_reason": "end_turn",
		},
	})

	select {
	case ev := <-eventCh:
		if ev.Event != "session.end" {
			t.Fatalf("event = %q, want session.end", ev.Event)
		}
		if ev.RuntimeID != "rt_1" {
			t.Fatalf("runtime_id = %q, want rt_1", ev.RuntimeID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for session.end; subscribe was likely never sent")
	}
}

func dialTestSupervisor(t *testing.T) (*client.Client, *control.ControlServer) {
	t.Helper()
	// A short directory keeps the AF_UNIX socket path under Windows' 108-byte
	// sockaddr_un.sun_path limit.
	dir, err := os.MkdirTemp("", "avc-")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socketPath := filepath.Join(dir, "ctrl.sock")

	srv, _ := controltest.NewServer(control.NewState("run_test", "", 0))
	if err := srv.Start(socketPath); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	t.Cleanup(func() { srv.Stop() })

	c, err := client.Dial(socketPath)
	if err != nil {
		t.Fatalf("dial control socket: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c, srv
}

func TestHistoryContext(t *testing.T) {
	c, srv := dialTestSupervisor(t)
	for seq := 1; seq <= 3; seq++ {
		srv.PublishEvent(events.Event{Event: "agent.status", Fields: map[string]any{"runtime_id": "rt_1", "seq": seq}})
	}
	got, err := c.HistoryContext(t.Context(), "rt_1", nil, 1)
	if err != nil || got.RuntimeID != "rt_1" || got.LatestSeq != 3 || len(got.Events) != 1 || got.Events[0]["seq"] != float64(3) {
		t.Fatalf("limited history: %+v, %v", got, err)
	}
	for _, id := range []string{"rt_1", "unknown"} {
		empty, err := c.HistoryContext(t.Context(), id, &got.LatestSeq, 10)
		if err != nil || empty.RuntimeID != id || empty.Events == nil || len(empty.Events) != 0 {
			t.Fatalf("empty history: %+v, %v", empty, err)
		}
	}
}
