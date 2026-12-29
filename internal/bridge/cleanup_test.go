package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/askclaim"
	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/messaging"
)

func TestSlowRetireDoesNotBlockConversationOperations(t *testing.T) {
	retireStarted := make(chan struct{})
	retireRelease := make(chan struct{})
	var startedOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(retireRelease) }) }
	defer release()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/register":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(body)
		case "/retire":
			startedOnce.Do(func() { close(retireStarted) })
			select {
			case <-retireRelease:
			case <-r.Context().Done():
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, "ok")
		}
	}))
	defer srv.Close()
	h := topLevel(t, srv.URL)
	h.call("session.bind", bindA)
	h.rpc(2, "session.unbind", bindA)
	select {
	case <-retireStarted:
	case <-time.After(time.Second):
		t.Fatal("retire was never entered")
	}
	h.rpc(3, "session.harness_name", `{"session_id":"alice","title":"during"}`)
	h.rpc(4, "session.bind", bindA)
	type decoded struct {
		res response
		err error
	}
	frames := make(chan decoded, 2)
	go func() {
		for range 2 {
			var res response
			err := h.out.Decode(&res)
			frames <- decoded{res, err}
		}
	}()
	got := map[string]response{}
	for len(got) < 2 {
		select {
		case frame := <-frames:
			if frame.err != nil {
				t.Fatal(frame.err)
			}
			got[string(frame.res.ID)] = frame.res
		case <-time.After(500 * time.Millisecond):
			t.Fatal("slow retire blocked publish or bind on the conversation")
		}
	}
	if pub := got["3"]; pub.Error != nil || pub.Result.(map[string]any)["ok"] != true {
		t.Fatalf("publish during retire: %+v", pub)
	}
	if bind := got["4"]; bind.Error == nil || bind.Error.Code != -32603 {
		t.Fatalf("bind during retire: %+v", bind)
	}
	release()
	h.expect("2", 0)
}

func TestGenerationCloseReleasesPublicationBeforeRetire(t *testing.T) {
	t.Setenv("AVENOR_HOME", t.TempDir())
	retireStarted := make(chan struct{})
	retireRelease := make(chan struct{})
	var startedOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(retireRelease) }) }
	defer release()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/retire" {
			startedOnce.Do(func() { close(retireStarted) })
			select {
			case <-retireRelease:
			case <-r.Context().Done():
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &session{ctx: ctx, output: ctx, host: "opencode", notifications: make(chan notification, 16)}
	p, err := childmessaging.NewMessageProvider(messaging.SurfaceOpenCode, childmessaging.Options{RunID: "r", Token: "t", BrokerURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	g := &generation{s: s, id: "alice", failures: map[string]bool{}}
	g.ctx, g.cancel = context.WithCancel(s.ctx)
	g.central = &bindingState{
		identity: messaging.MessageBindResult{BrokerURL: srv.URL, RunID: "r", RunToken: "t"},
		provider: &askclaim.Provider{MessageProvider: p, Dir: t.TempDir()},
	}
	s.conversations.Store("alice", &conversation{state: bound, generation: 1, current: g})
	closed := make(chan struct{})
	go func() {
		g.close()
		close(closed)
	}()
	select {
	case <-retireStarted:
	case <-time.After(time.Second):
		t.Fatal("retire was never entered")
	}
	done := make(chan response, 1)
	go func() {
		done <- s.publish(ctx, request{JSONRPC: "2.0", ID: json.RawMessage(`1`), Method: "session.activity", Params: json.RawMessage(`{"session_id":"alice","status":"running"}`)})
	}()
	select {
	case res := <-done:
		if res.Error != nil {
			t.Fatal(res.Error)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("slow retire held publication lock across publish")
	}
	release()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("generation close did not finish")
	}
}
