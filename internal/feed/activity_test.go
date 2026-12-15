package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestPooActivityPublishesTheSessionsOwnRowWhenItChanges(t *testing.T) {
	var mu sync.Mutex
	var beats []map[string]any
	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if r.URL.Path == "/heartbeat" {
			mu.Lock()
			beats = append(beats, body)
			mu.Unlock()
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer broker.Close()

	dir, err := os.MkdirTemp("", "obs")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "wire.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	update := func(rows string) string {
		return `{"jsonrpc":"2.0","method":"observe/update","params":{"sessions":[` + rows + `]}}` + "\n"
	}
	other := `{"session_id":"other","working_dir":"/elsewhere","admission":"busy","pending_permissions":1}`
	mine := func(admission string, pending int) string {
		return fmt.Sprintf(`{"session_id":"mine","working_dir":"/work/repo","admission":%q,"pending_permissions":%d}`, admission, pending)
	}
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		for _, line := range []string{
			update(other + "," + mine("open", 0)),
			`{"jsonrpc":"2.0","method":"observe/heartbeat"}` + "\n",
			update(mine("open", 0) + "," + other),
			update(mine("busy", 0)),
			update(mine("busy", 1)),
			update(mine("closing", 0)),
		} {
			_, _ = conn.Write([]byte(line))
		}
		time.Sleep(time.Second)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go PooActivity{Socket: socket, SessionID: "mine", BrokerURL: broker.URL, RunID: "rt_bound", Token: "tok"}.Run(ctx)

	want := []string{"idle false", "running false", "running true", "ended false"}
	deadline := time.Now().Add(4 * time.Second)
	for {
		mu.Lock()
		var got []string
		for _, beat := range beats {
			if beat["run_id"] != "rt_bound" || beat["token"] != "tok" || beat["session_id"] != "mine" ||
				beat["backend"] != "poo" || beat["dir"] != "/work/repo" {
				t.Fatalf("heartbeat %v", beat)
			}
			got = append(got, fmt.Sprintf("%v %v", beat["status"], beat["pending_permission"]))
		}
		mu.Unlock()
		if fmt.Sprint(got) == fmt.Sprint(want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("heartbeats %v, want %v (one per change, the session's own row only)", got, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
